"""Classify creation certainty, preserve row identity, and activate only complete verified batches."""
import asyncio
import logging
import math
import time
from asyncio import sleep
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from time import monotonic
from typing import Literal
from uuid import UUID

import httpx
from pydantic import TypeAdapter, ValidationError

from app.models import BatchReport, HospitalResult, HospitalRow, UpstreamHospital
from app.upstream import HospitalAPI

logger = logging.getLogger("uvicorn.error")
hospital_list = TypeAdapter(list[UpstreamHospital])


@dataclass
class Creation:
    """Retain a row outcome and machine-readable recovery metadata across attempts."""
    result: HospitalResult
    timed_out: bool = False
    upstream_status: int | None = None
    retry_not_before: float | None = None

    @property
    def confirmed(self) -> bool:
        """Identify creations with a usable ID and a confirmed creation state, regardless of activation."""
        return self.result.hospital_id is not None and self.result.status in {
            "created_inactive", "created_and_activated", "activation_failed", "activation_unknown",
        }

    @property
    def retryable(self) -> bool:
        """Permit replay only for an explicit HTTP 429 rejection, never an uncertain creation."""
        return self.result.status == "creation_failed" and self.upstream_status == 429


@dataclass
class BatchState:
    """Retain original row numbers, known outcomes, retry input, and cumulative execution time."""
    total: int
    rows: dict[int, HospitalRow]
    creations: dict[int, Creation] = field(default_factory=dict)
    elapsed_seconds: float = 0.0


class ResumeVerificationFailed(Exception):
    """Stop recovery before mutations when the upstream batch cannot be verified safely."""
    def __init__(self, message: str, status_code: int = 502):
        """Preserve the processing HTTP status separately from the readable refusal reason."""
        self.status_code = status_code
        super().__init__(message)


def retry_deadline(value: str | None) -> float | None:
    """Convert a valid Retry-After delay or HTTP date into a monotonic deadline; ignore invalid values."""
    if value is None:
        return None
    try:
        value = value.strip()
        if value.isascii() and value.isdecimal():
            seconds = float(value)
        else:
            deadline = parsedate_to_datetime(value)
            if deadline.tzinfo is None:
                return None
            seconds = (deadline - datetime.now(timezone.utc)).total_seconds()
        if not math.isfinite(seconds):
            return None
        return monotonic() + max(0, seconds)
    except (ValueError, TypeError, OverflowError):
        return None


@dataclass
class Activation:
    """Distinguish confirmed active, confirmed inactive, and unknown batch activation state."""
    active: bool | None
    error: str | None = None
    timed_out: bool = False


async def create_hospital(api: HospitalAPI, row: HospitalRow, batch_id: UUID) -> Creation:
    """POST one original row once; classify rejection, confirmed creation, or uncertain side effects."""
    result = HospitalResult(row=row.row, name=row.name, status="creation_unknown")
    timed_out = False
    upstream_status = None
    retry_not_before = None
    try:
        response = await api.request("POST", "hospitals/", json={
            "name": row.name, "address": row.address, "phone": row.phone,
            "creation_batch_id": str(batch_id),
        })
        upstream_status = response.status_code
        if upstream_status == 429:
            retry_not_before = retry_deadline(response.headers.get("Retry-After"))
        # A lost response can hide a successful write; only explicit rejection is safe to replay.
        if response.is_success:
            hospital = UpstreamHospital.model_validate(response.json())
            result.hospital_id = hospital.id
            if hospital.creation_batch_id != batch_id or hospital.active:
                result.error = "Creation response did not confirm an inactive hospital in this batch."
            else:
                result.status = "created_inactive"
        elif 400 <= response.status_code < 500 and response.status_code != 408:
            result.status = "creation_failed"
            result.error = f"Upstream rejected creation (HTTP {response.status_code})."
        else:
            timed_out = response.status_code in {408, 504}
            result.error = f"Creation outcome is uncertain (HTTP {response.status_code}); request was not retried."
    except (TimeoutError, httpx.TimeoutException):
        timed_out = True
        result.error = "Creation timed out; the hospital may exist. Request was not retried."
    except httpx.HTTPError:
        result.error = "Creation response was lost or unavailable; the hospital may exist. Request was not retried."
    except (ValueError, ValidationError):
        result.error = "Creation returned an unusable response; the hospital may exist. Request was not retried."
    logger.info("batch=%s row=%s hospital_id=%s outcome=%s", batch_id, row.row, result.hospital_id, result.status)
    return Creation(result, timed_out, upstream_status, retry_not_before)


async def activate_batch(api: HospitalAPI, batch_id: UUID, ids: set[int]) -> Activation:
    """Try activation at most twice, reconciling exact batch state before any replay."""
    path = f"hospitals/batch/{batch_id}"
    timed_out = False
    error = "Activation response could not be confirmed."
    for attempt in range(1, 3):
        retryable = False
        try:
            response = await api.request("PATCH", path + "/activate")
            if response.status_code == 200:
                body = response.json()
                count = body.get("activated_count") if isinstance(body, dict) else None
                if type(count) is int and count == len(ids):
                    return Activation(True)
                error = "Activation returned an invalid or unexpected activated_count."
            else:
                timed_out |= response.status_code in {408, 504}
                retryable = response.status_code == 408 or response.is_server_error
                error = f"Activation returned HTTP {response.status_code}."
        except (TimeoutError, httpx.TimeoutException):
            timed_out = True
            retryable = True
            error = "Activation timed out."
        except httpx.HTTPError:
            retryable = True
            error = "Activation response was unavailable."
        except ValueError:
            error = "Activation returned an unusable response."

        if retryable and attempt == 1:
            await sleep(0.5)

        # Check state before another PATCH: the previous attempt may have succeeded.
        try:
            response = await api.request("GET", path)
            if response.status_code == 404:
                return Activation(False, error + " Batch lookup returned 404: batch is missing.", timed_out)
            if response.status_code == 200:
                hospitals = hospital_list.validate_python(response.json())
                if (len(hospitals) == len(ids) and {hospital.id for hospital in hospitals} == ids
                        and all(hospital.creation_batch_id == batch_id for hospital in hospitals)):
                    if all(hospital.active for hospital in hospitals):
                        return Activation(True)
                    if all(not hospital.active for hospital in hospitals):
                        if retryable and attempt == 1:
                            logger.info("batch=%s activation_attempt=2 outcome=retry_after_verified_inactive_lookup", batch_id)
                            continue
                        return Activation(False, error + f" Lookup confirmed that all hospitals are inactive after {attempt} PATCH attempt(s).", timed_out)
        except (TimeoutError, httpx.TimeoutException):
            timed_out = True
        except (httpx.HTTPError, ValueError, ValidationError):
            pass
        break
    return Activation(None, error + f" Batch lookup could not establish a complete, consistent state; stopped after {attempt} PATCH attempt(s).", timed_out)


async def verify_resume_batch(api: HospitalAPI, batch_id: UUID, ids: set[int], total: int) -> bool:
    """Return whether the complete batch is already active; never mutate it."""
    try:
        response = await api.request("GET", f"hospitals/batch/{batch_id}")
        if response.status_code == 404 and not ids:
            return False
        if response.status_code != 200:
            raise ResumeVerificationFailed(
                f"Resume verification failed (HTTP {response.status_code}); no mutations were attempted.",
                504 if response.status_code in {408, 504} else 502,
            )
        hospitals = hospital_list.validate_python(response.json())
        if (len(hospitals) != len(ids) or {h.id for h in hospitals} != ids
                or any(h.creation_batch_id != batch_id for h in hospitals)):
            raise ResumeVerificationFailed("Resume verification found missing or unexpected hospitals; no mutations were attempted.")
        if all(not h.active for h in hospitals):
            return False
        if len(ids) == total and all(h.active for h in hospitals):
            return True
        raise ResumeVerificationFailed("Resume verification found mixed or prematurely active hospitals; no mutations were attempted.")
    except (TimeoutError, httpx.TimeoutException) as exc:
        raise ResumeVerificationFailed("Resume verification timed out; no mutations were attempted.", 504) from exc
    except (httpx.HTTPError, ValueError) as exc:
        raise ResumeVerificationFailed("Resume verification returned an unavailable or unusable response; no mutations were attempted.") from exc


async def process_batch(
    api: HospitalAPI, state: BatchState, start: float, batch_id: UUID,
    on_progress: Callable[[Literal["verifying", "creating", "activating"], int], None], *, resume: bool = False,
) -> tuple[BatchReport, int]:
    """Merge one execution into the original batch, draining row tasks before cancellation escapes."""
    # Confirmed rows keep their IDs; legitimate duplicate input rows are never matched by values.
    rows = [state.rows[key] for key in sorted(state.rows)
            if not resume or (key in state.creations and state.creations[key].retryable)]
    known_ids = {c.result.hospital_id for c in state.creations.values() if c.confirmed}
    completed = len(known_ids)
    logger.info("batch=%s total=%s retry_rows=%s outcome=started", batch_id, state.total, len(rows))
    already_active = False
    if resume:
        on_progress("verifying", completed)
        already_active = await verify_resume_batch(api, batch_id, known_ids, state.total)
    for creation in state.creations.values():
        if creation.confirmed:
            creation.result.status = "created_inactive"
    if rows:
        on_progress("creating", completed)

    async def create_row(row):
        """Publish each classified outcome immediately while retaining its original CSV position."""
        nonlocal completed
        creation = await create_hospital(api, row, batch_id)
        state.creations[row.row] = creation
        completed += 1
        on_progress("creating", completed)
        return creation

    tasks = [asyncio.create_task(create_row(row)) for row in rows]
    try:
        creations = await asyncio.gather(*tasks)
    except BaseException as exc:
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if isinstance(exc, asyncio.CancelledError):
            logger.warning("batch=%s outcome=interrupted upstream_records_may_exist=true", batch_id)
        raise
    # An upstream ID collision destroys row identity, so it must block activation and future resume.
    seen_ids = set(known_ids)
    for creation in creations:
        result = creation.result
        if result.status == "created_inactive":
            if result.hospital_id in seen_ids:
                result.status = "creation_unknown"
                result.error = "Upstream returned a hospital ID already assigned to another row."
            seen_ids.add(result.hospital_id)
    creations = [state.creations[key] for key in sorted(state.creations)]
    processed = sum(c.confirmed for c in creations)
    failed = sum(c.result.status == "creation_failed" for c in creations)
    unknown = state.total - processed - failed
    activation = Activation(already_active)
    # Activation is a barrier: every original row must have a confirmed, distinct creation.
    if processed == state.total:
        if not already_active:
            on_progress("activating", completed)
            activation = await activate_batch(api, batch_id, seen_ids)
        status = "created_and_activated" if activation.active is True else "activation_failed" if activation.active is False else "activation_unknown"
        for creation in creations:
            creation.result.status = status
    response_code = 200 if activation.active is True else 504 if activation.timed_out or any(c.timed_out for c in creations) else 502
    report = BatchReport(
        batch_id=batch_id, total_hospitals=state.total, processed_hospitals=processed,
        failed_hospitals=failed, unknown_hospitals=unknown,
        processing_time_seconds=round(state.elapsed_seconds + time.perf_counter() - start, 4),
        batch_activated=activation.active, activation_error=activation.error,
        hospitals=[c.result for c in creations],
    )
    logger.info("batch=%s outcome=finished created=%s failed=%s unknown=%s activated=%s duration=%.3fs", batch_id, processed, failed, unknown, activation.active, report.processing_time_seconds)
    return report, response_code

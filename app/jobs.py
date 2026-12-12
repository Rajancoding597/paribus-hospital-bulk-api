"""In-memory job ownership, progress history, safe resume admission, and shutdown draining."""
import asyncio
import logging
import math
from dataclasses import dataclass
from time import monotonic, perf_counter
from typing import Literal
from uuid import UUID, uuid4

from app.bulk import BatchState, ResumeVerificationFailed, process_batch
from app.models import BatchReport, HospitalRow, JobProgress
from app.upload_limits import AdmissionLease
from app.upstream import HospitalAPI

logger = logging.getLogger("uvicorn.error")
HISTORY_SECONDS = 30 * 60
MAX_FINISHED_JOBS = 100


@dataclass
class Job:
    """Pair a public progress snapshot with private retry state and terminal retention time."""
    progress: JobProgress
    batch: BatchState
    finished_at: float | None = None


class ResumeRejected(Exception):
    """Describe a local recovery refusal without modifying the previous job result."""
    def __init__(self, status_code: int, code: str, message: str, retry_after: int | None = None):
        """Keep a stable reason code and an optional cooldown for the HTTP error response."""
        self.status_code = status_code
        self.code = code
        self.retry_after = retry_after
        super().__init__(message)


class JobManager:
    """Own tasks and bounded history for one worker; the admission lease owns processing capacity."""
    def __init__(self, api: HospitalAPI):
        """Start an empty registry and task set tied to the lifespan-owned upstream client."""
        self.api = api
        # shortcut: single-process, in-memory history; restart recovery needs durable storage.
        self.jobs: dict[UUID, Job] = {}
        self.tasks: set[asyncio.Task] = set()
        self.closing = False

    def _prune(self) -> None:
        """Expire terminal jobs and evict the oldest excess entries; never evict a running attempt."""
        now = monotonic()
        finished = sorted(
            ((key, job.finished_at) for key, job in self.jobs.items() if job.finished_at is not None),
            key=lambda item: item[1],
        )
        excess = max(0, len(finished) - MAX_FINISHED_JOBS)
        for index, (key, finished_at) in enumerate(finished):
            if index < excess or now - finished_at >= HISTORY_SECONDS:
                del self.jobs[key]

    def get(self, batch_id: UUID) -> JobProgress | None:
        """Prune history and return a deep copy so response consumers cannot mutate stored progress."""
        self._prune()
        job = self.jobs.get(batch_id)
        return job.progress.model_copy(deep=True) if job else None

    def submit(self, rows: list[HospitalRow], start: float, lease: AdmissionLease) -> tuple[Job, asyncio.Task]:
        """Register a fresh UUID before scheduling work and roll back registration if scheduling fails."""
        if self.closing:
            raise RuntimeError("Job manager is shutting down")
        self._prune()
        batch_id = uuid4()
        job = Job(JobProgress(batch_id=batch_id, total_hospitals=len(rows), pending_rows=len(rows)),
                  BatchState(len(rows), {row.row: row for row in rows}))
        self.jobs[batch_id] = job
        try:
            task = self._start(job, start, lease)
        except BaseException:
            del self.jobs[batch_id]
            raise
        return job, task

    def resume(self, batch_id: UUID, start: float, lease: AdmissionLease) -> Job:
        """Check eligibility and claim the original job without yielding, preventing duplicate recovery."""
        if self.closing:
            raise ResumeRejected(503, "shutting_down", "The service is shutting down.")
        self._prune()
        job = self.jobs.get(batch_id)
        if job is None:
            raise ResumeRejected(404, "not_found", "Batch progress not found or expired.")
        progress = job.progress
        if job.finished_at is None:
            raise ResumeRejected(409, "already_running", "This batch is already being processed.")
        if progress.status == "succeeded":
            raise ResumeRejected(409, "already_succeeded", "This batch has already succeeded.")
        if progress.status == "cancelled" or progress.report is None or progress.result_http_status == 500:
            raise ResumeRejected(409, "unsupported_failure", "Cancelled or internally failed batches cannot be resumed safely.")
        creations = job.batch.creations
        if progress.report.unknown_hospitals or any(c.result.status == "creation_unknown" for c in creations.values()):
            raise ResumeRejected(409, "uncertain_creation", "This batch cannot be resumed safely because one or more hospitals may already have been created.")
        if len(creations) != job.batch.total:
            raise ResumeRejected(409, "incomplete_checkpoint", "This batch has incomplete row outcomes and cannot be resumed safely.")
        rejected = {row: c for row, c in creations.items() if not c.confirmed}
        if any(not c.retryable for c in rejected.values()):
            raise ResumeRejected(409, "permanent_rejection", "Original-data resume supports only confirmed HTTP 429 creation rejections.")
        if not rejected.keys() <= job.batch.rows.keys():
            raise ResumeRejected(409, "missing_retry_data", "Original data needed to retry this batch is unavailable.")
        remaining = max((c.retry_not_before or 0 for c in rejected.values()), default=0) - monotonic()
        if remaining > 0:
            raise ResumeRejected(429, "retry_cooldown", "The upstream Retry-After cooldown has not elapsed.", math.ceil(remaining))
        previous = progress.model_copy(deep=True)
        finished_at = job.finished_at
        # No await between eligibility, claiming the existing job, and scheduling it.
        job.finished_at = None
        progress.status = "accepted"
        progress.attempt += 1
        progress.completed_rows = job.batch.total - len(rejected)
        progress.pending_rows = len(rejected)
        progress.report = None
        progress.result_http_status = None
        progress.error = None
        try:
            self._start(job, start, lease, previous.report)
        except BaseException:
            job.progress = previous
            job.finished_at = finished_at
            raise
        return job

    def _start(self, job: Job, start: float, lease: AdmissionLease,
               previous_report: BatchReport | None = None) -> asyncio.Task:
        """Attach task ownership to the lease and finalize even tasks cancelled before their first step."""
        batch_id = job.progress.batch_id
        lease.attach_job()
        coroutine = self._run(job, start, previous_report)
        try:
            task = asyncio.create_task(coroutine)
        except BaseException:
            coroutine.close()
            lease.job_finished()
            raise
        self.tasks.add(task)

        def finished(task):
            """Publish terminal state, discard unnecessary retry input, and release job ownership once."""
            self.tasks.discard(task)
            if task.cancelled():
                job.progress.status = "cancelled"
                job.progress.error = "Processing cancelled; upstream calls may have completed."
                logger.warning("batch=%s outcome=cancelled upstream_records_may_exist=true", batch_id)
            elif (error := task.exception()) is not None:
                job.progress.status = "failed"
                job.progress.result_http_status = 500
                job.progress.error = "Internal processing error; upstream calls may have completed."
                logger.error("batch=%s outcome=internal_error", batch_id,
                             exc_info=(type(error), error, error.__traceback__))
            else:
                report, status = task.result()
                report.processing_time_seconds = round(job.batch.elapsed_seconds, 4)
                job.progress.report = report
                job.progress.result_http_status = status
                job.progress.status = "succeeded" if status == 200 else "failed"
            # Only rejected 429 rows need original values; successful rows retain IDs and outcomes.
            if job.progress.report is None or job.progress.status == "succeeded":
                job.batch.rows.clear()
            else:
                job.batch.rows = {row: data for row, data in job.batch.rows.items()
                                  if row in job.batch.creations and job.batch.creations[row].retryable}
            job.finished_at = monotonic()
            lease.job_finished()
            self._prune()

        # Finalize here too: cancellation before _run starts still releases the lease.
        task.add_done_callback(finished)
        return task

    async def _run(self, job: Job, start: float, previous_report: BatchReport | None) -> tuple[BatchReport, int]:
        """Forward lightweight progress updates and preserve known results if resume verification fails."""
        def update(status: Literal["verifying", "creating", "activating"], completed: int):
            """Update phase and row counts together; completed rows do not imply successful activation."""
            job.progress.status = status
            job.progress.completed_rows = completed
            job.progress.pending_rows = job.batch.total - completed

        try:
            return await process_batch(self.api, job.batch, start, job.progress.batch_id, update,
                                       resume=previous_report is not None)
        except ResumeVerificationFailed as exc:
            if previous_report is None:
                raise
            job.progress.error = str(exc)
            logger.warning("batch=%s outcome=resume_verification_failed", job.progress.batch_id)
            return previous_report, exc.status_code
        finally:
            # Exclude the user's pause between resume attempts from cumulative processing time.
            job.batch.elapsed_seconds += max(0, perf_counter() - start)

    async def close(self) -> None:
        """Cancel and await all owned jobs before application shutdown closes the upstream client."""
        self.closing = True
        tasks = list(self.tasks)
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

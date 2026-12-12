"""Safe original-data recovery, exact upstream identity checks, and refusal of ambiguous writes."""
import asyncio
import json
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from uuid import UUID, uuid4

import httpx
import pytest

from app.bulk import retry_deadline
from app.models import HospitalRow
from tests.conftest import csv_rows
from tests.test_progress import BULK, service, terminal


async def failed_upload(client, directory, count=2, rejected=None, status=429, headers=None):
    """Create a normal failed checkpoint using controlled rejection responses."""
    rejected = {"Hospital1"} if rejected is None else rejected
    directory.create_override = lambda request, data: httpx.Response(status, headers=headers) if data["name"] in rejected else None
    response = await client.post(BULK, files={"file": ("h.csv", csv_rows(count))})
    assert response.status_code in {502, 504}
    return response.json()


def resume_url(report):
    """Address recovery using the original report batch ID."""
    return f"{BULK}/{report['batch_id']}/resume"


def test_resume_retries_only_two_rate_limited_rows_and_preserves_eighteen_ids(directory):
    async def scenario():
        async with service(directory) as (app, client):
            original = await failed_upload(client, directory, 20, {"Hospital18", "Hospital19"})
            known = {r["row"]: r["hospital_id"] for r in original["hospitals"] if r["hospital_id"]}
            assert len(known) == 18
            job = app.state.jobs.jobs[UUID(original["batch_id"])]
            assert set(job.batch.rows) == {19, 20}
            assert all(job.batch.creations[n].upstream_status == 429 for n in [19, 20])
            directory.create_override = None
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            assert accepted.status_code == 202
            assert accepted.json() == {"batch_id": original["batch_id"], "status_url": f"{BULK}/{original['batch_id']}"}
            assert accepted.headers["Location"] == accepted.json()["status_url"]
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "succeeded" and result["attempt"] == 2
            assert result["total_hospitals"] == result["completed_rows"] == 20
            assert result["pending_rows"] == 0 and result["result_http_status"] == 200
            report = result["report"]
            assert report["batch_id"] == original["batch_id"]
            assert (report["processed_hospitals"], report["failed_hospitals"], report["unknown_hospitals"]) == (20, 0, 0)
            assert [r["row"] for r in report["hospitals"]] == list(range(1, 21))
            assert all(r["hospital_id"] == known[r["row"]] for r in report["hospitals"] if r["row"] in known)
            extra = directory.calls[before:]
            assert [r.method for r in extra] == ["GET", "POST", "POST", "PATCH"]
            assert {json.loads(r.content)["name"] for r in extra if r.method == "POST"} == {"Hospital18", "Hospital19"}
            assert {json.loads(r.content)["creation_batch_id"] for r in extra if r.method == "POST"} == {original["batch_id"]}
            assert report["processing_time_seconds"] >= original["processing_time_seconds"]
            assert not job.batch.rows and not app.state.jobs.tasks
            before = len(directory.calls)
            assert (await client.post(resume_url(original))).json()["detail"]["code"] == "already_succeeded"
            assert len(directory.calls) == before
    asyncio.run(scenario())


@pytest.mark.parametrize("duplicate_id", [False, True])
def test_identical_csv_rows_and_original_values_are_not_matched_or_recreated(directory, duplicate_id):
    async def scenario():
        calls = 0

        def reject_first(request, data):
            nonlocal calls
            calls += 1
            return httpx.Response(429) if calls == 1 else None

        directory.create_override = reject_first
        content = 'name,address,phone\nHôpital," Road, Unit 1 ",00123\nHôpital," Road, Unit 1 ",00123\n'.encode()
        async with service(directory) as (_, client):
            initial = await client.post(BULK, files={"file": ("h.csv", content)})
            original = initial.json()
            old_id = original["hospitals"][1]["hospital_id"]
            if duplicate_id:
                directory.create_override = lambda request, data: httpx.Response(200, json={**data, "id": old_id, "active": False})
            else:
                directory.create_override = None
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            posts = [r for r in directory.calls if r.method == "POST"]
            assert len(posts) == 3 and posts[0].content == posts[-1].content
            assert json.loads(posts[-1].content)["phone"] == "00123"
            report = result["report"]
            assert report["hospitals"][1]["hospital_id"] == old_id
            if duplicate_id:
                assert result["status"] == "failed" and report["unknown_hospitals"] == 1
                assert report["hospitals"][0]["status"] == "creation_unknown"
                assert report["hospitals"][1]["status"] == "created_inactive"
                before = len(directory.calls)
                refusal = await client.post(resume_url(original))
                assert refusal.status_code == 409 and refusal.json()["detail"]["code"] == "uncertain_creation"
                assert len(directory.calls) == before
            else:
                assert result["status"] == "succeeded" and len(directory.records) == 2
                assert report["hospitals"][0]["hospital_id"] != old_id
    asyncio.run(scenario())


def test_all_rejected_batch_can_resume_when_lookup_is_404(directory):
    async def scenario():
        async with service(directory) as (_, client):
            original = await failed_upload(client, directory, rejected={"Hospital0", "Hospital1"})
            assert not directory.records
            directory.create_override = None
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "succeeded"
            assert [r.method for r in directory.calls[before:]] == ["GET", "POST", "POST", "PATCH"]
            assert result["report"]["processed_hospitals"] == 2
    asyncio.run(scenario())


def test_confirmed_rows_are_never_scheduled_even_if_their_original_input_is_retained(directory):
    async def scenario():
        async with service(directory) as (app, client):
            original = await failed_upload(client, directory)
            job = app.state.jobs.jobs[UUID(original["batch_id"])]
            job.batch.rows[1] = HospitalRow(1, "Hospital0", "Road", "+000")
            directory.create_override = None
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "succeeded"
            posts = [r for r in directory.calls[before:] if r.method == "POST"]
            assert len(posts) == 1 and json.loads(posts[0].content)["name"] == "Hospital1"
            assert result["report"]["hospitals"][0]["hospital_id"] == original["hospitals"][0]["hospital_id"]
    asyncio.run(scenario())


@pytest.mark.parametrize("already_active", [False, True])
def test_activation_recovery_never_creates_hospitals(directory, already_active):
    async def scenario():
        directory.activation_override = lambda request, records: httpx.Response(503)
        async with service(directory) as (app, client):
            initial = await client.post(BULK, files={"file": ("h.csv", csv_rows(2))})
            original = initial.json()
            assert original["processed_hospitals"] == 2 and not original["batch_activated"]
            assert not app.state.jobs.jobs[UUID(original["batch_id"])].batch.rows
            directory.activation_override = None
            for record in directory.records.values():
                record["active"] = already_active
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "succeeded" and result["report"]["batch_activated"] is True
            assert [r.method for r in directory.calls[before:]] == (["GET"] if already_active else ["GET", "PATCH"])
            assert [r["hospital_id"] for r in result["report"]["hospitals"]] == [r["hospital_id"] for r in original["hospitals"]]
    asyncio.run(scenario())


def test_uncertain_activation_can_be_verified_without_recreating_anything(directory):
    async def scenario():
        directory.activation_override = lambda request, records: httpx.Response(503)
        directory.lookup_override = lambda request, records: httpx.Response(503)
        async with service(directory) as (_, client):
            initial = await client.post(BULK, files={"file": ("h.csv", csv_rows(2))})
            original = initial.json()
            assert original["batch_activated"] is None and original["unknown_hospitals"] == 0
            directory.activation_override = directory.lookup_override = None
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "succeeded"
            assert [r.method for r in directory.calls[before:]] == ["GET", "PATCH"]
    asyncio.run(scenario())


def test_repeated_429s_do_not_automatically_replay_and_attempts_update(directory):
    async def scenario():
        async with service(directory) as (_, client):
            original = await failed_upload(client, directory)
            for attempt in [2, 3]:
                before = len(directory.calls)
                accepted = await client.post(resume_url(original))
                result = await terminal(client, accepted.json()["status_url"])
                assert result["status"] == "failed" and result["attempt"] == attempt
                assert result["completed_rows"] == 2 and result["pending_rows"] == 0
                assert result["report"]["failed_hospitals"] == 1
                assert [r.method for r in directory.calls[before:]] == ["GET", "POST"]
    asyncio.run(scenario())


@pytest.mark.parametrize("status,reason", [(400, "permanent_rejection"), (422, "permanent_rejection"),
                                         (500, "uncertain_creation"), (503, "uncertain_creation"),
                                         (408, "uncertain_creation"), (504, "uncertain_creation"),
                                         (200, "uncertain_creation")])
def test_unsupported_creation_outcomes_are_refused_without_changing_the_job(directory, status, reason):
    async def scenario():
        async with service(directory) as (_, client):
            original = await failed_upload(client, directory, status=status)
            url = f"{BULK}/{original['batch_id']}"
            snapshot = (await client.get(url)).json()
            before = len(directory.calls)
            response = await client.post(resume_url(original))
            assert response.status_code == 409 and response.json()["detail"]["code"] == reason
            if reason == "uncertain_creation":
                assert response.json()["detail"]["message"] == "This batch cannot be resumed safely because one or more hospitals may already have been created."
            assert (await client.get(url)).json() == snapshot
            assert len(directory.calls) == before
    asyncio.run(scenario())


def test_permanent_rejection_blocks_the_whole_batch_even_with_429_rows(directory):
    async def scenario():
        directory.create_override = lambda request, data: httpx.Response(429 if data["name"] == "Hospital1" else 422) if data["name"] != "Hospital0" else None
        async with service(directory) as (_, client):
            original = (await client.post(BULK, files={"file": ("h.csv", csv_rows(3))})).json()
            before = len(directory.calls)
            response = await client.post(resume_url(original))
            assert response.status_code == 409 and response.json()["detail"]["code"] == "permanent_rejection"
            assert len(directory.calls) == before
    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["missing", "extra", "wrong_batch", "mixed", "active_partial", "invalid_boolean", "bad_json", "server_error", "timeout", "http_timeout"])
def test_verification_failure_never_mutates_and_preserves_prior_row_results(directory, mode):
    async def scenario():
        async with service(directory) as (_, client):
            original = await failed_upload(client, directory, count=3, rejected={"Hospital2"})
            directory.create_override = None

            def lookup(request, records):
                rows = [dict(r) for r in records]
                if mode == "missing":
                    return httpx.Response(404)
                if mode == "extra":
                    rows.append({**rows[0], "id": 999})
                elif mode == "wrong_batch":
                    rows[0]["creation_batch_id"] = str(uuid4())
                elif mode == "mixed":
                    rows[0]["active"] = True
                elif mode == "active_partial":
                    for row in rows:
                        row["active"] = True
                elif mode == "invalid_boolean":
                    rows[0]["active"] = "false"
                elif mode == "bad_json":
                    return httpx.Response(200, content=b"bad")
                elif mode == "server_error":
                    return httpx.Response(503)
                elif mode == "timeout":
                    raise httpx.ReadTimeout("unavailable")
                elif mode == "http_timeout":
                    return httpx.Response(504)
                return httpx.Response(200, json=rows)

            directory.lookup_override = lookup
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            assert accepted.status_code == 202
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "failed" and result["attempt"] == 2
            assert result["result_http_status"] == (504 if mode in {"timeout", "http_timeout"} else 502)
            assert result["error"] and "no mutations" in result["error"]
            assert result["report"]["hospitals"] == original["hospitals"]
            assert [r.method for r in directory.calls[before:]] == ["GET"]
    asyncio.run(scenario())


def test_simultaneous_resumes_claim_one_execution_and_expose_verifying(directory):
    async def scenario():
        release, verifying = asyncio.Event(), asyncio.Event()
        block = False

        async def upstream(request):
            if block and request.method == "GET":
                verifying.set()
                await release.wait()
            return await directory(request)

        async with service(upstream) as (_, client):
            original = await failed_upload(client, directory)
            directory.create_override = None
            block = True
            try:
                responses = await asyncio.gather(client.post(resume_url(original)), client.post(resume_url(original)))
                assert sorted(r.status_code for r in responses) == [202, 409]
                rejected = next(r for r in responses if r.status_code == 409)
                assert rejected.json()["detail"]["code"] == "already_running"
                await asyncio.wait_for(verifying.wait(), 1)
                snapshot = (await client.get(f"{BULK}/{original['batch_id']}")).json()
                assert snapshot["status"] == "verifying" and snapshot["attempt"] == 2
                assert snapshot["completed_rows"] == 1 and snapshot["pending_rows"] == 1
                assert snapshot["report"] is None
                release.set()
                assert (await terminal(client, f"{BULK}/{original['batch_id']}"))["status"] == "succeeded"
                assert [r.method for r in directory.calls] == ["POST", "POST", "GET", "POST", "PATCH"]
            finally:
                release.set()
    asyncio.run(scenario())


def test_numeric_retry_after_uses_latest_deadline_and_rejections_do_not_change_attempt(directory, monkeypatch):
    async def scenario():
        now = [100.0]
        monkeypatch.setattr("app.bulk.monotonic", lambda: now[0])
        monkeypatch.setattr("app.jobs.monotonic", lambda: now[0])
        directory.create_override = lambda request, data: httpx.Response(429, headers={"Retry-After": "30" if data["name"] == "Hospital1" else "60"}) if data["name"] != "Hospital0" else None
        async with service(directory) as (_, client):
            original = (await client.post(BULK, files={"file": ("h.csv", csv_rows(3))})).json()
            before = len(directory.calls)
            for elapsed, expected in [(0, 60), (30, 30)]:
                now[0] = 100 + elapsed
                response = await client.post(resume_url(original))
                assert response.status_code == 429 and response.headers["Retry-After"] == str(expected)
                snapshot = (await client.get(f"{BULK}/{original['batch_id']}")).json()
                assert snapshot["attempt"] == 1 and snapshot["report"] == original
            assert len(directory.calls) == before
            now[0] = 160
            directory.create_override = None
            accepted = await client.post(resume_url(original))
            assert accepted.status_code == 202
            assert (await terminal(client, accepted.json()["status_url"]))["status"] == "succeeded"
    asyncio.run(scenario())


@pytest.mark.parametrize("value", [None, "", "nonsense", "-1", "1.5", "inf", "1e309", "9" * 400])
def test_invalid_retry_after_is_not_guessed(value):
    assert retry_deadline(value) is None


def test_http_date_retry_after_and_past_deadlines(monkeypatch):
    now = datetime(2026, 12, 13, tzinfo=timezone.utc)

    class Clock:
        @staticmethod
        def now(tz):
            return now

    monkeypatch.setattr("app.bulk.datetime", Clock)
    monkeypatch.setattr("app.bulk.monotonic", lambda: 100.0)
    assert retry_deadline(format_datetime(now + timedelta(seconds=90), usegmt=True)) == 190
    assert retry_deadline(format_datetime(now - timedelta(seconds=90), usegmt=True)) == 100
    assert retry_deadline("0") == 100


@pytest.mark.parametrize("body", [b"{}", b"name,address\nA,R\n", b"null"])
def test_resume_rejects_body_or_replacement_data(directory, body):
    async def scenario():
        async with service(directory) as (_, client):
            original = await failed_upload(client, directory)
            before = len(directory.calls)
            response = await client.post(resume_url(original), content=body)
            assert response.status_code == 422 and response.json()["detail"]["code"] == "unexpected_body"
            snapshot = (await client.get(f"{BULK}/{original['batch_id']}")).json()
            assert snapshot["attempt"] == 1 and snapshot["report"] == original
            assert len(directory.calls) == before
    asyncio.run(scenario())


def test_resume_unknown_malformed_and_restart_are_rejected_without_upstream_calls(directory):
    async def scenario():
        async with service(directory) as (_, client):
            assert (await client.post(f"{BULK}/{uuid4()}/resume")).status_code == 404
            assert (await client.post(f"{BULK}/invalid/resume")).status_code == 422
            assert not directory.calls
            original = await failed_upload(client, directory)
        before = len(directory.calls)
        async with service(directory) as (_, client):
            assert (await client.post(resume_url(original))).status_code == 404
        assert len(directory.calls) == before
    asyncio.run(scenario())


def test_resume_schema_documents_async_response_refusals_and_attempts(directory):
    async def scenario():
        async with service(directory) as (_, client):
            schema = (await client.get("/openapi.json")).json()
        operation = schema["paths"][BULK + "/{batch_id}/resume"]["post"]
        assert "requestBody" not in operation
        assert set(operation["responses"]) >= {"202", "404", "409", "422", "429", "503"}
        assert operation["responses"]["202"]["content"]["application/json"]["schema"]["$ref"].endswith("/BulkAccepted")
        progress = schema["components"]["schemas"]["JobProgress"]["properties"]
        assert "verifying" in progress["status"]["enum"] and progress["attempt"]["default"] == 1
        assert not directory.calls
    asyncio.run(scenario())

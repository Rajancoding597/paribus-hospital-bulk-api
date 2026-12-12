"""Recovery ownership across capacity, cancellation, history expiry, and multiple attempts."""
import asyncio
import time
from uuid import UUID

import httpx
import pytest

from app.jobs import HISTORY_SECONDS, MAX_FINISHED_JOBS, JobManager
from app.models import HospitalRow
from app.upload_limits import AdmissionLease
from app.upstream import HospitalAPI, Settings
from tests.conftest import csv_rows
from tests.test_progress import BULK, service, terminal
from tests.test_resume import failed_upload, resume_url


def test_uploads_and_resumes_share_five_slots_and_twenty_upstream_calls(directory):
    async def scenario():
        release, saturated = asyncio.Event(), asyncio.Event()
        block = False
        active = peak = 0

        async def upstream(request):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                if block:
                    if active == 20:
                        saturated.set()
                    await release.wait()
                return await directory(request)
            finally:
                active -= 1

        async with service(upstream) as (app, client):
            originals = [await failed_upload(client, directory) for _ in range(4)]
            directory.create_override = None
            block = True
            try:
                accepted = [await client.post(resume_url(report)) for report in originals[:3]]
                accepted += [await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(20, f"New{i}-"))}) for i in range(2)]
                assert all(r.status_code == 202 for r in accepted)
                await asyncio.wait_for(saturated.wait(), 1)
                assert len(app.state.jobs.tasks) == 5

                async def unread():
                    pytest.fail("Full bulk capacity must reject before body reading")
                    yield b""

                for url in [resume_url(originals[3]), BULK + "?wait=false"]:
                    response = await client.post(url, content=unread(), headers={"Content-Type": "multipart/form-data; boundary=x"})
                    assert response.status_code == 503 and response.headers["Retry-After"] == "5"
                before = len(directory.calls)
                assert (await client.post(BULK + "/validate", files={"file": ("h.csv", csv_rows(20))})).status_code == 200
                for response in accepted:
                    assert (await client.get(response.json()["status_url"])).status_code == 200
                assert len(directory.calls) == before and active == peak == 20
                release.set()
                await asyncio.wait_for(asyncio.gather(*list(app.state.jobs.tasks)), 2)
                for response in accepted:
                    assert (await terminal(client, response.json()["status_url"]))["status"] == "succeeded"
                assert active == 0 and not app.state.jobs.tasks
                assert (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).status_code == 200
            finally:
                release.set()
    asyncio.run(scenario())


def test_running_then_cancelled_job_is_not_resumable(directory):
    async def scenario():
        entered = asyncio.Event()

        async def upstream(request):
            entered.set()
            await asyncio.Future()

        async with service(upstream) as (app, client):
            request = asyncio.create_task(client.post(BULK, files={"file": ("h.csv", csv_rows(1))}))
            await asyncio.wait_for(entered.wait(), 1)
            batch = next(iter(app.state.jobs.jobs))
            url = f"{BULK}/{batch}/resume"
            response = await client.post(url)
            assert response.status_code == 409 and response.json()["detail"]["code"] == "already_running"
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
            response = await client.post(url)
            assert response.status_code == 409 and response.json()["detail"]["code"] == "unsupported_failure"
            assert not directory.calls
    asyncio.run(scenario())


def test_internal_failure_cannot_be_resumed(directory):
    async def scenario():
        def fail(request, data):
            raise RuntimeError("private internal failure")
        directory.create_override = fail
        async with service(directory) as (_, client):
            accepted = await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(1))})
            result = await terminal(client, accepted.json()["status_url"])
            assert result["result_http_status"] == 500 and result["report"] is None
            before = len(directory.calls)
            response = await client.post(f"{accepted.json()['status_url']}/resume")
            assert response.status_code == 409 and response.json()["detail"]["code"] == "unsupported_failure"
            assert len(directory.calls) == before
    asyncio.run(scenario())


def test_active_resume_is_not_expired_and_retention_restarts_at_completion(directory, monkeypatch):
    async def scenario():
        now = [100.0]
        monkeypatch.setattr("app.jobs.monotonic", lambda: now[0])
        release, verifying = asyncio.Event(), asyncio.Event()

        async def upstream(request):
            if request.method == "GET":
                verifying.set()
                await release.wait()
            return await directory(request)

        async with service(upstream) as (_, client):
            original = await failed_upload(client, directory)
            directory.create_override = None
            now[0] += HISTORY_SECONDS - 1
            try:
                accepted = await client.post(resume_url(original))
                assert accepted.status_code == 202
                await asyncio.wait_for(verifying.wait(), 1)
                now[0] += HISTORY_SECONDS * 3
                snapshot = (await client.get(accepted.json()["status_url"])).json()
                assert snapshot["status"] == "verifying" and snapshot["attempt"] == 2
                release.set()
                assert (await terminal(client, accepted.json()["status_url"]))["status"] == "succeeded"
                now[0] += HISTORY_SECONDS - 1
                assert (await client.get(accepted.json()["status_url"])).status_code == 200
                now[0] += 1
                before = len(directory.calls)
                assert (await client.post(resume_url(original))).status_code == 404
                assert len(directory.calls) == before
            finally:
                release.set()
    asyncio.run(scenario())


def test_evicted_batch_cannot_be_resumed(directory):
    async def scenario():
        async with service(directory) as (app, client):
            reports = [await failed_upload(client, directory, count=1, rejected={"Hospital0"})
                       for _ in range(MAX_FINISHED_JOBS + 1)]
            assert len(app.state.jobs.jobs) == MAX_FINISHED_JOBS
            before = len(directory.calls)
            assert (await client.post(resume_url(reports[0]))).status_code == 404
            assert len(directory.calls) == before
    asyncio.run(scenario())


def test_resume_processing_time_accumulates_active_work_and_excludes_user_wait(directory, monkeypatch):
    async def scenario():
        clock = [0.0]
        monkeypatch.setattr("app.jobs.perf_counter", lambda: clock[0])

        async def upstream(request):
            clock[0] += 1
            return await directory(request)

        directory.create_override = lambda request, data: httpx.Response(429) if data["name"] == "Retry" else None
        async with httpx.AsyncClient(base_url="https://directory.test", transport=httpx.MockTransport(upstream)) as client:
            manager = JobManager(HospitalAPI(client, Settings()))
            lease = AdmissionLease(lambda: None)
            job, task = manager.submit([HospitalRow(1, "Keep", "R", None), HospitalRow(2, "Retry", "R", None)], clock[0], lease)
            lease.response_finished()
            await task
            assert job.progress.report.processing_time_seconds == 2
            clock[0] += 1000
            directory.create_override = None
            lease = AdmissionLease(lambda: None)
            manager.resume(job.progress.batch_id, clock[0], lease)
            lease.response_finished()
            await asyncio.gather(*list(manager.tasks))
            assert job.progress.status == "succeeded" and job.progress.attempt == 2
            assert job.progress.report.processing_time_seconds == 5
            await manager.close()
    asyncio.run(scenario())


def test_failed_scheduling_restores_the_prior_job_and_releases_the_lease(directory, monkeypatch):
    async def scenario():
        async with service(directory) as (app, client):
            original = await failed_upload(client, directory)
            manager = app.state.jobs
            batch = UUID(original["batch_id"])
            prior = manager.get(batch)
            finished_at = manager.jobs[batch].finished_at
            released = []
            lease = AdmissionLease(lambda: released.append(True))

            def cannot_schedule(coroutine):
                raise RuntimeError("cannot schedule")

            with monkeypatch.context() as patch:
                patch.setattr("app.jobs.asyncio.create_task", cannot_schedule)
                with pytest.raises(RuntimeError, match="cannot schedule"):
                    manager.resume(batch, time.perf_counter(), lease)
            lease.response_finished()
            assert released == [True] and not manager.tasks
            assert manager.get(batch) == prior and manager.jobs[batch].finished_at == finished_at
    asyncio.run(scenario())


def test_activation_retry_budget_is_bounded_for_each_resume_attempt(directory):
    async def scenario():
        directory.activation_override = lambda request, records: httpx.Response(503)
        async with service(directory) as (_, client):
            original = (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).json()
            assert directory.activation_sizes == [1, 1]
            before = len(directory.calls)
            accepted = await client.post(resume_url(original))
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "failed" and result["attempt"] == 2
            assert [r.method for r in directory.calls[before:]] == ["GET", "PATCH", "GET", "PATCH", "GET"]
            assert directory.activation_sizes == [1, 1, 1, 1]
    asyncio.run(scenario())


def test_resume_cancellation_drains_work_and_prevents_further_resume(directory):
    async def scenario():
        entered, drained = asyncio.Event(), asyncio.Event()
        block = False

        async def upstream(request):
            if block and request.method == "GET":
                entered.set()
                try:
                    await asyncio.Future()
                finally:
                    drained.set()
            return await directory(request)

        async with service(upstream) as (app, client):
            original = await failed_upload(client, directory)
            block = True
            accepted = await client.post(resume_url(original))
            await asyncio.wait_for(entered.wait(), 1)
            task = next(iter(app.state.jobs.tasks))
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            assert drained.is_set() and not app.state.jobs.tasks
            snapshot = (await client.get(accepted.json()["status_url"])).json()
            assert snapshot["status"] == "cancelled" and snapshot["report"] is None
            before = len(directory.calls)
            assert (await client.post(resume_url(original))).status_code == 409
            assert len(directory.calls) == before
    asyncio.run(scenario())

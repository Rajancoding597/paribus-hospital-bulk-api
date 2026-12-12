"""Job/lease lifecycle regressions, including cancellation before a coroutine first executes."""
import asyncio
import time

import httpx
import pytest

from app.jobs import HISTORY_SECONDS, MAX_FINISHED_JOBS, JobManager
from app.main import create_app
from app.models import HospitalRow
from app.upload_limits import AdmissionLease
from app.upstream import HospitalAPI, Settings
from tests.conftest import csv_rows


@pytest.mark.parametrize("response_first", [False, True])
def test_lease_requires_both_response_and_job_and_releases_once(response_first):
    released = []
    lease = AdmissionLease(lambda: released.append(True))
    lease.attach_job()
    first, second = ((lease.response_finished, lease.job_finished) if response_first
                     else (lease.job_finished, lease.response_finished))
    first()
    assert not released
    second()
    assert released == [True]
    first()
    second()
    assert released == [True]


def test_job_cancelled_before_first_execution_still_finalizes_and_releases(directory):
    async def scenario():
        async with httpx.AsyncClient(base_url="https://directory.test", transport=httpx.MockTransport(directory)) as client:
            manager = JobManager(HospitalAPI(client, Settings()))
            released = []
            lease = AdmissionLease(lambda: released.append(True))
            job, _ = manager.submit([HospitalRow(1, "A", "R", None)], time.perf_counter(), lease)
            lease.response_finished()
            assert not released
            await manager.close()
            assert manager.get(job.progress.batch_id).status == "cancelled"
            assert manager.get(job.progress.batch_id).pending_rows == 1
            assert not manager.tasks and not directory.calls
            assert released == [True] and not client.is_closed
            await manager.close()
            assert released == [True]
    asyncio.run(scenario())


def test_history_expires_at_thirty_minutes_and_snapshots_are_copies(directory, monkeypatch):
    async def scenario():
        now = [100.0]
        monkeypatch.setattr("app.jobs.monotonic", lambda: now[0])
        async with httpx.AsyncClient(base_url="https://directory.test", transport=httpx.MockTransport(directory)) as client:
            manager = JobManager(HospitalAPI(client, Settings()))
            lease = AdmissionLease(lambda: None)
            job, task = manager.submit([HospitalRow(1, "A", "R", None)], time.perf_counter(), lease)
            lease.response_finished()
            await task
            batch = job.progress.batch_id
            snapshot = manager.get(batch)
            snapshot.report.hospitals[0].name = "Changed"
            assert manager.get(batch).report.hospitals[0].name == "A"
            now[0] += HISTORY_SECONDS - 1
            assert manager.get(batch) is not None
            now[0] += 1
            assert manager.get(batch) is None
            await manager.close()
    asyncio.run(scenario())


def test_history_cap_and_expiry_never_evict_an_active_job(directory, monkeypatch):
    async def scenario():
        now = [0.0]
        monkeypatch.setattr("app.jobs.monotonic", lambda: now[0])
        release = asyncio.Event()

        async def upstream(request):
            if request.method == "POST" and b'"Pending"' in request.content:
                await release.wait()
            return await directory(request)

        async with httpx.AsyncClient(base_url="https://directory.test", transport=httpx.MockTransport(upstream)) as client:
            manager = JobManager(HospitalAPI(client, Settings()))
            pending_lease = AdmissionLease(lambda: None)
            pending, pending_task = manager.submit([HospitalRow(1, "Pending", "R", None)], time.perf_counter(), pending_lease)
            pending_lease.response_finished()
            ids = []
            try:
                for _ in range(MAX_FINISHED_JOBS + 1):
                    now[0] += 1
                    lease = AdmissionLease(lambda: None)
                    job, task = manager.submit([HospitalRow(1, "A", "R", None)], time.perf_counter(), lease)
                    lease.response_finished()
                    await task
                    ids.append(job.progress.batch_id)
                assert len(manager.jobs) == MAX_FINISHED_JOBS + 1
                assert manager.get(ids[0]) is None and manager.get(ids[-1]) is not None
                assert manager.get(pending.progress.batch_id) is not None
                now[0] += HISTORY_SECONDS
                assert manager.get(pending.progress.batch_id) is not None
                assert len(manager.jobs) == 1
            finally:
                release.set()
                await pending_task
                await manager.close()
    asyncio.run(scenario())


def test_shutdown_drains_jobs_before_closing_the_http_transport(directory):
    async def scenario():
        entered, drained = asyncio.Event(), asyncio.Event()

        class Transport(httpx.AsyncBaseTransport):
            closed = False

            async def handle_async_request(self, request):
                entered.set()
                try:
                    await asyncio.Future()
                finally:
                    assert not self.closed
                    drained.set()

            async def aclose(self):
                assert drained.is_set()
                self.closed = True

        transport = Transport()
        app = create_app(Settings(base_url="https://directory.test"), transport)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app.test") as client:
                accepted = await client.post("/hospitals/bulk?wait=false", files={"file": ("h.csv", csv_rows(1))})
                assert accepted.status_code == 202
                await asyncio.wait_for(entered.wait(), 1)
        assert transport.closed and drained.is_set() and not app.state.jobs.tasks
        assert next(iter(app.state.jobs.jobs.values())).progress.status == "cancelled"
    asyncio.run(scenario())

"""Polling and background-job ownership under success, saturation, cancellation, and shutdown."""
import asyncio
import json
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import httpx
import pytest

from app.main import create_app
from app.models import BatchReport
from app.upstream import Settings
from tests.conftest import csv_rows

BULK = "/hospitals/bulk"


@asynccontextmanager
async def service(directory):
    """Yield an offline app/client pair while preserving access to the job manager."""
    app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(directory))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app.test") as client:
            yield app, client


async def poll_until(client, url, condition):
    """Bound polling until a test-observable phase or result appears."""
    async with asyncio.timeout(2):
        while True:
            response = await client.get(url)
            assert response.status_code == 200
            assert response.headers["Cache-Control"] == "no-store"
            body = response.json()
            assert body["completed_rows"] + body["pending_rows"] == body["total_hospitals"]
            if condition(body):
                return body
            await asyncio.sleep(0)


async def terminal(client, url):
    """Wait for any terminal job state without assuming successful processing."""
    return await poll_until(client, url, lambda body: body["status"] in {"succeeded", "failed", "cancelled"})


@pytest.mark.parametrize("query", ["", "?wait=true"])
def test_sync_contract_is_unchanged_and_report_can_be_polled(directory, query):
    async def scenario():
        async with service(directory) as (app, client):
            response = await client.post(BULK + query, files={"file": ("h.csv", csv_rows(2))})
            assert response.status_code == 200
            report = response.json()
            assert set(report) == set(BatchReport.model_fields)
            snapshot = await terminal(client, f"{BULK}/{report['batch_id']}")
            assert snapshot["status"] == "succeeded" and snapshot["result_http_status"] == 200
            assert snapshot["report"] == report
            assert snapshot["completed_rows"] == 2 and snapshot["pending_rows"] == 0
            assert not app.state.jobs.tasks
            assert len(directory.calls) == 3
    asyncio.run(scenario())


def test_background_progress_updates_before_activation_and_keeps_csv_order(directory):
    async def scenario():
        gates = {f"Hospital{i}": asyncio.Event() for i in range(3)}
        activating, activate = asyncio.Event(), asyncio.Event()

        async def controlled(request):
            if request.method == "POST":
                await gates[json.loads(request.content)["name"]].wait()
            if request.method == "PATCH":
                activating.set()
                await activate.wait()
            return await directory(request)

        async with service(controlled) as (app, client):
            try:
                accepted = await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(3))})
                assert accepted.status_code == 202
                body = accepted.json()
                assert set(body) == {"batch_id", "status_url"}
                assert UUID(body["batch_id"]).version == 4
                assert body["status_url"] == accepted.headers["Location"] == f"{BULK}/{body['batch_id']}"
                initial = (await client.get(body["status_url"])).json()
                assert initial["status"] in {"accepted", "creating"}
                assert initial["completed_rows"] == 0 and initial["pending_rows"] == 3
                assert initial["report"] is initial["result_http_status"] is initial["error"] is None
                gates["Hospital2"].set()
                first = await poll_until(client, body["status_url"], lambda p: p["completed_rows"] == 1)
                assert first["status"] == "creating" and first["report"] is None
                gates["Hospital0"].set()
                await poll_until(client, body["status_url"], lambda p: p["completed_rows"] == 2)
                gates["Hospital1"].set()
                await asyncio.wait_for(activating.wait(), 1)
                calls_before_polling = len(directory.calls)
                for _ in range(3):
                    snapshot = (await client.get(body["status_url"])).json()
                    assert snapshot["status"] == "activating" and snapshot["completed_rows"] == 3
                    assert snapshot["pending_rows"] == 0 and snapshot["report"] is None
                assert len(directory.calls) == calls_before_polling
                activate.set()
                final = await terminal(client, body["status_url"])
                assert final["status"] == "succeeded" and final["result_http_status"] == 200
                assert final["report"]["batch_id"] == body["batch_id"]
                assert [r["name"] for r in final["report"]["hospitals"]] == [f"Hospital{i}" for i in range(3)]
                assert directory.finish_order == ["Hospital2", "Hospital0", "Hospital1"]
                assert {json.loads(r.content)["creation_batch_id"] for r in directory.calls if r.method == "POST"} == {body["batch_id"]}
                assert not app.state.jobs.tasks
            finally:
                for gate in gates.values():
                    gate.set()
                activate.set()
    asyncio.run(scenario())


@pytest.mark.parametrize("status,code,failed,unknown", [(429, 502, 1, 0), (503, 502, 0, 1), (408, 504, 0, 1)])
def test_background_failures_keep_final_report_and_do_not_retry_creation(directory, status, code, failed, unknown):
    async def scenario():
        directory.create_override = lambda request, data: httpx.Response(status) if data["name"] == "Hospital1" else None
        async with service(directory) as (_, client):
            accepted = await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(2))})
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "failed" and result["result_http_status"] == code
            assert result["completed_rows"] == 2 and result["pending_rows"] == 0
            report = result["report"]
            assert (report["processed_hospitals"], report["failed_hospitals"], report["unknown_hospitals"]) == (1, failed, unknown)
            assert report["batch_activated"] is False
            assert [r.method for r in directory.calls] == ["POST", "POST"]
    asyncio.run(scenario())


@pytest.mark.parametrize("recover", [False, True])
def test_background_mode_uses_existing_activation_reconciliation_and_retry(directory, recover):
    async def scenario():
        def activation(request, records):
            if recover:
                for row in records:
                    row["active"] = True
                raise httpx.ReadTimeout("lost activation response")
            return httpx.Response(503)
        directory.activation_override = activation
        async with service(directory) as (_, client):
            accepted = await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(1))})
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == ("succeeded" if recover else "failed")
            assert result["result_http_status"] == (200 if recover else 502)
            assert result["report"]["batch_activated"] is recover
            assert [r.method for r in directory.calls] == (["POST", "PATCH", "GET"] if recover else ["POST", "PATCH", "GET", "PATCH", "GET"])
    asyncio.run(scenario())


@pytest.mark.parametrize("sixth_query", ["", "?wait=false"])
def test_five_background_jobs_keep_capacity_after_202_and_allow_validation(directory, sixth_query):
    async def scenario():
        release, saturated = asyncio.Event(), asyncio.Event()
        active = peak = 0

        async def blocked(request):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                if request.method == "POST":
                    if active == 20:
                        saturated.set()
                    await release.wait()
                return await directory(request)
            finally:
                active -= 1

        async with service(blocked) as (app, client):
            try:
                accepted = [await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(20, f"B{i}-"))}) for i in range(5)]
                assert all(r.status_code == 202 for r in accepted)
                await asyncio.wait_for(saturated.wait(), 1)

                async def unread():
                    pytest.fail("A full background pool must reject before reading the body")
                    yield b""

                response = await client.post(BULK + sixth_query, content=unread(), headers={"Content-Type": "multipart/form-data; boundary=x"})
                assert response.status_code == 503 and response.headers["Retry-After"] == "5"
                for response in accepted:
                    assert (await client.get(response.json()["status_url"])).status_code == 200
                validated = await client.post(BULK + "/validate", files={"file": ("h.csv", csv_rows(20))})
                assert validated.status_code == 200 and active == 20
                assert (await client.get("/health")).status_code == 200
                release.set()
                # Capacity must recover even when nobody polls the finished jobs.
                await asyncio.wait_for(asyncio.gather(*list(app.state.jobs.tasks)), 1)
                for response in accepted:
                    assert (await terminal(client, response.json()["status_url"]))["status"] == "succeeded"
                assert not app.state.jobs.tasks and active == 0 and peak == 20
                assert (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).status_code == 200
                assert len([r for r in directory.calls if r.method == "POST"]) == 101
            finally:
                release.set()
    asyncio.run(scenario())


def test_sync_cancellation_drains_rows_records_cancellation_and_recovers_capacity(directory):
    async def scenario():
        entered, drained = asyncio.Event(), asyncio.Event()
        blocking = True

        async def upstream(request):
            if blocking:
                entered.set()
                try:
                    await asyncio.Future()
                finally:
                    drained.set()
            return await directory(request)

        async with service(upstream) as (app, client):
            request = asyncio.create_task(client.post(BULK, files={"file": ("h.csv", csv_rows(1))}))
            await asyncio.wait_for(entered.wait(), 1)
            batch = next(iter(app.state.jobs.jobs))
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
            assert drained.is_set() and not app.state.jobs.tasks
            result = await terminal(client, f"{BULK}/{batch}")
            assert result["status"] == "cancelled" and result["pending_rows"] == 1
            assert result["report"] is result["result_http_status"] is None
            blocking = False
            assert (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).status_code == 200
    asyncio.run(scenario())


def test_internal_error_cancels_sibling_rows_and_exposes_sanitized_failure(directory):
    async def scenario():
        entered, drained = asyncio.Event(), asyncio.Event()

        async def broken(request):
            data = json.loads(request.content)
            if data["name"] == "Hospital0":
                await entered.wait()
                raise RuntimeError("SECRET INTERNAL DETAILS")
            entered.set()
            try:
                await asyncio.Future()
            finally:
                drained.set()

        async with service(broken) as (app, client):
            accepted = await client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(2))})
            result = await terminal(client, accepted.json()["status_url"])
            assert result["status"] == "failed" and result["result_http_status"] == 500
            assert result["report"] is None and "SECRET" not in json.dumps(result)
            assert drained.is_set() and not app.state.jobs.tasks
    asyncio.run(scenario())


@pytest.mark.parametrize("query", ["?wait=false", "?wait=true", "?wait=invalid"])
def test_invalid_uploads_create_no_job(directory, query):
    async def scenario():
        async with service(directory) as (app, client):
            response = await client.post(BULK + query, files={"file": ("bad.csv", b"name,address\nBad,\n")})
            assert response.status_code == 422
            assert not app.state.jobs.jobs and not app.state.jobs.tasks and not directory.calls
            assert (await client.post(BULK + "/validate", files={"file": ("h.csv", csv_rows(1))})).status_code == 200
            assert not app.state.jobs.jobs
    asyncio.run(scenario())


def test_unknown_malformed_restart_and_schema_contract(directory):
    async def scenario():
        async with service(directory) as (_, client):
            missing = await client.get(f"{BULK}/{uuid4()}")
            assert missing.status_code == 404 and missing.headers["Cache-Control"] == "no-store"
            assert (await client.get(BULK + "/not-a-uuid")).status_code == 422
            response = await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})
            old_batch = response.json()["batch_id"]
            schema = (await client.get("/openapi.json")).json()
            operation = schema["paths"][BULK]["post"]
            assert operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].endswith("/BatchReport")
            assert operation["responses"]["202"]["content"]["application/json"]["schema"]["$ref"].endswith("/BulkAccepted")
            assert next(p for p in operation["parameters"] if p["name"] == "wait")["schema"]["default"] is True
        before = len(directory.calls)
        async with service(directory) as (_, client):
            assert (await client.get(f"{BULK}/{old_batch}")).status_code == 404
        assert len(directory.calls) == before
    asyncio.run(scenario())


def test_completed_jobs_hold_capacity_until_the_202_response_finishes(directory):
    async def scenario():
        app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(directory))
        release, full = asyncio.Event(), asyncio.Event()
        blocked = 0

        async def slow_responses(scope, receive, send):
            status = None

            async def wrapped_send(message):
                nonlocal status, blocked
                if message["type"] == "http.response.start":
                    status = message["status"]
                if message["type"] == "http.response.body" and status == 202:
                    blocked += 1
                    if blocked == 5:
                        full.set()
                    await release.wait()
                await send(message)

            await app(scope, receive, wrapped_send)

        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(slow_responses), base_url="http://app.test") as client:
                requests = [asyncio.create_task(client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(1))})) for _ in range(5)]
                try:
                    await asyncio.wait_for(full.wait(), 1)
                    await asyncio.gather(*list(app.state.jobs.tasks))
                    assert all(j.progress.status == "succeeded" for j in app.state.jobs.jobs.values())
                    assert (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).status_code == 503
                finally:
                    release.set()
                    results = await asyncio.gather(*requests)
                assert all(r.status_code == 202 for r in results)
                assert (await client.post(BULK, files={"file": ("h.csv", csv_rows(1))})).status_code == 200
    asyncio.run(scenario())


def test_lost_202_response_does_not_cancel_the_accepted_job(directory):
    async def scenario():
        entered, release, sending = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def upstream(request):
            if request.method == "POST":
                entered.set()
                await release.wait()
            return await directory(request)

        app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(upstream))

        async def lost_response(scope, receive, send):
            async def blocked_send(message):
                if message["type"] == "http.response.body" and scope["method"] == "POST":
                    sending.set()
                    await asyncio.Future()
                await send(message)
            await app(scope, receive, blocked_send)

        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(lost_response), base_url="http://app.test") as client:
                request = asyncio.create_task(client.post(BULK + "?wait=false", files={"file": ("h.csv", csv_rows(1))}))
                await asyncio.wait_for(sending.wait(), 1)
                await asyncio.wait_for(entered.wait(), 1)
                batch = next(iter(app.state.jobs.jobs))
                request.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await request
                assert len(app.state.jobs.tasks) == 1
                release.set()
                result = await terminal(client, f"{BULK}/{batch}")
                assert result["status"] == "succeeded"
    asyncio.run(scenario())

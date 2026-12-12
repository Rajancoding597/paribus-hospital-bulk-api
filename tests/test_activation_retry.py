"""Activation fault scenarios verify state checks, retry bounds, and asynchronous delay ownership."""
import asyncio
from uuid import uuid4

import httpx
import pytest

from app.bulk import activate_batch
from app.main import create_app
from app.upstream import Settings
from tests.conftest import app_client, csv_rows


def activation_failure(mode):
    """Construct a repeatable timeout, transport, or HTTP activation fault."""
    if type(mode) is int:
        return httpx.Response(mode)
    if mode == "timeout":
        raise httpx.ReadTimeout("activation response lost")
    if mode == "deadline":
        raise TimeoutError("activation deadline exceeded")
    if mode == "connect":
        raise httpx.ConnectError("connection failed")
    if mode == "protocol":
        raise httpx.RemoteProtocolError("connection closed")
    if mode == "malformed_json":
        return httpx.Response(200, content=b"not-json")
    if mode == "bad_count":
        return httpx.Response(200, json={"activated_count": 99})
    if mode == "boolean_count":
        return httpx.Response(200, json={"activated_count": True})
    if mode == "missing_count":
        return httpx.Response(200, json={})
    raise AssertionError(f"Unknown test mode: {mode}")


@pytest.mark.parametrize("failure", [408, 500, 502, 503, 504, "timeout", "deadline", "connect", "protocol"])
def test_transient_failure_retries_once_after_verified_inactive_lookup(directory, upload, failure, activation_wait):
    def activate(request, records):
        if len(directory.activation_sizes) == 1:
            return activation_failure(failure)
        for record in records:
            record["active"] = True
        return httpx.Response(200, json={"activated_count": len(records)})

    directory.activation_override = activate
    response = upload(directory, csv_rows(3))
    body = response.json()
    assert response.status_code == 200 and body["batch_activated"] is True
    assert (body["processed_hospitals"], body["failed_hospitals"], body["unknown_hospitals"]) == (3, 0, 0)
    assert body["activation_error"] is None
    assert all(row["status"] == "created_and_activated" for row in body["hospitals"])
    assert [request.method for request in directory.calls] == ["POST", "POST", "POST", "PATCH", "GET", "PATCH"]
    assert directory.activation_sizes == [3, 3]
    assert directory.calls[-1].url == directory.calls[-3].url
    activation_wait.assert_awaited_once_with(0.5)


@pytest.mark.parametrize("failure", [400, 401, 403, 404, 409, 422, 429, 307,
                                    "malformed_json", "bad_count", "boolean_count", "missing_count"])
def test_non_retryable_activation_failure_stops_after_inactive_lookup(directory, upload, failure, activation_wait):
    directory.activation_override = lambda request, records: activation_failure(failure)
    response = upload(directory, csv_rows(2))
    body = response.json()
    assert response.status_code == 502 and body["batch_activated"] is False
    assert [request.method for request in directory.calls] == ["POST", "POST", "PATCH", "GET"]
    assert all(row["status"] == "activation_failed" for row in body["hospitals"])
    activation_wait.assert_not_awaited()


@pytest.mark.parametrize("second_failure,final_state,status,active", [
    (500, "inactive", 502, False),
    ("timeout", "inactive", 504, False),
    ("deadline", "inactive", 504, False),
    ("connect", "inactive", 502, False),
    (400, "active", 200, True),
    ("bad_count", "active", 200, True),
    ("malformed_json", "active", 200, True),
    ("timeout", "active", 200, True),
    ("connect", "active", 200, True),
    (500, "active", 200, True),
    (500, "mixed", 502, None),
    (500, "missing", 502, False),
    (500, "incomplete", 502, None),
    (500, "unavailable", 502, None),
    (500, "lookup_timeout", 504, None),
    (500, "lookup_malformed", 502, None),
    ("bad_count", "inactive", 502, False),
    ("malformed_json", "inactive", 502, False),
    (400, "inactive", 502, False),
])
def test_second_patch_failure_uses_final_lookup_without_third_attempt(
    directory, upload, second_failure, final_state, status, active, activation_wait,
):
    def activate(request, records):
        if len(directory.activation_sizes) == 1:
            return httpx.Response(503)
        if final_state == "active":
            for record in records:
                record["active"] = True
        elif final_state == "mixed":
            records[0]["active"] = True
        return activation_failure(second_failure)

    lookups = 0

    def lookup(request, records):
        nonlocal lookups
        lookups += 1
        if lookups == 1:
            assert len(records) == 2 and all(record["active"] is False for record in records)
            return httpx.Response(200, json=records)
        if final_state == "missing":
            return httpx.Response(404)
        if final_state == "incomplete":
            return httpx.Response(200, json=records[:1])
        if final_state == "unavailable":
            return httpx.Response(503)
        if final_state == "lookup_timeout":
            raise httpx.ReadTimeout("lookup response lost")
        if final_state == "lookup_malformed":
            return httpx.Response(200, content=b"not-json")
        return httpx.Response(200, json=records)

    directory.activation_override = activate
    directory.lookup_override = lookup
    response = upload(directory, csv_rows(2))
    body = response.json()
    assert response.status_code == status and body["batch_activated"] is active
    assert (body["processed_hospitals"], body["failed_hospitals"], body["unknown_hospitals"]) == (2, 0, 0)
    assert [request.method for request in directory.calls] == ["POST", "POST", "PATCH", "GET", "PATCH", "GET"]
    assert directory.activation_sizes == [2, 2]
    expected_row_status = "created_and_activated" if active is True else "activation_failed" if active is False else "activation_unknown"
    assert all(row["status"] == expected_row_status for row in body["hospitals"])
    assert bool(body["activation_error"]) is (active is not True)
    activation_wait.assert_awaited_once_with(0.5)


@pytest.mark.parametrize("second_failure", [500, 400, "connect"])
def test_first_timeout_remains_504_when_retry_fails_without_a_timeout(directory, upload, second_failure):
    def activate(request, records):
        return activation_failure("timeout" if len(directory.activation_sizes) == 1 else second_failure)

    directory.activation_override = activate
    response = upload(directory)
    assert response.status_code == 504
    assert response.json()["batch_activated"] is False
    assert [request.method for request in directory.calls] == ["POST", "PATCH", "GET", "PATCH", "GET"]


def test_real_per_call_deadline_can_recover_on_second_activation(directory):
    async def scenario():
        methods = []

        async def delayed_first_patch(request):
            methods.append(request.method)
            if request.method == "PATCH" and methods.count("PATCH") == 1:
                await asyncio.sleep(0.1)
            return await directory(request)

        async with app_client(delayed_first_patch, timeout=0.01) as client:
            response = await client.post("/hospitals/bulk", files={"file": ("h.csv", csv_rows(2))})
        assert response.status_code == 200 and response.json()["batch_activated"] is True
        assert methods == ["POST", "POST", "PATCH", "GET", "PATCH"]

    asyncio.run(scenario())


def test_wait_precedes_lookup_and_allows_late_activation_to_finish(directory, upload, activation_wait):
    events = []

    def activate(request, records):
        events.append("PATCH")
        return httpx.Response(503)

    async def finish_original_activation(seconds):
        events.append(("wait", seconds))
        for record in directory.records.values():
            record["active"] = True

    def lookup(request, records):
        events.append("GET")
        return httpx.Response(200, json=records)

    directory.activation_override = activate
    directory.lookup_override = lookup
    activation_wait.side_effect = finish_original_activation
    response = upload(directory, csv_rows(2))
    assert response.status_code == 200 and response.json()["batch_activated"] is True
    assert events == ["PATCH", ("wait", 0.5), "GET"]
    activation_wait.assert_awaited_once_with(0.5)


def test_wait_yields_without_holding_shared_upstream_slot(directory, activation_wait):
    async def scenario():
        batch_id = uuid4()
        directory.records[101] = {
            "id": 101, "name": "Hospital", "address": "Road",
            "creation_batch_id": str(batch_id), "active": False,
        }
        paused = asyncio.Event()
        resume = asyncio.Event()

        async def pause(seconds):
            assert seconds == 0.5
            paused.set()
            await resume.wait()

        def activate(request, records):
            if len(directory.activation_sizes) == 1:
                return httpx.Response(503)
            for record in records:
                record["active"] = True
            return httpx.Response(200, json={"activated_count": 1})

        activation_wait.side_effect = pause
        directory.activation_override = activate
        app = create_app(Settings(base_url="https://directory.test", concurrency=1), httpx.MockTransport(directory))
        async with app.router.lifespan_context(app):
            api = app.state.hospital_api
            task = asyncio.create_task(activate_batch(api, batch_id, {101}))
            try:
                await asyncio.wait_for(paused.wait(), timeout=1)
                assert not task.done()
                # With only one slot, this unrelated request would block if the wait held it.
                lookup = await asyncio.wait_for(api.request("GET", f"hospitals/batch/{batch_id}"), timeout=1)
                assert lookup.status_code == 200 and lookup.json()[0]["active"] is False
            finally:
                resume.set()
                result = await asyncio.wait_for(task, timeout=1)
        assert result.active is True
        assert [request.method for request in directory.calls] == ["PATCH", "GET", "GET", "PATCH"]
        activation_wait.assert_awaited_once_with(0.5)

    asyncio.run(scenario())

"""Required upload contract, ordered row outcomes, uncertainty classification, and shared outgoing capacity."""
import asyncio
import json
from uuid import UUID, uuid4

import httpx
import pytest

from app.csv_upload import MAX_FILE_BYTES
from app.main import create_app
from app.upstream import Settings
from tests.conftest import app_client, csv_rows


def mutation_calls(directory, method):
    """Filter captured upstream requests by mutation method for ordering/count assertions."""
    return [request for request in directory.calls if request.method == method]


def assert_counts(body, processed, failed, unknown):
    """Check the three outcome counters and their conservation of the original total."""
    assert (body["processed_hospitals"], body["failed_hospitals"], body["unknown_hospitals"]) == (processed, failed, unknown)
    assert body["total_hospitals"] == processed + failed + unknown


@pytest.mark.parametrize("count", [1, 20])
def test_success_has_one_batch_and_one_activation_after_all_creations(directory, upload, count, activation_wait):
    response = upload(directory, csv_rows(count))
    assert response.status_code == 200
    body = response.json()
    assert UUID(body["batch_id"]).version == 4
    assert_counts(body, count, 0, 0)
    assert body["batch_activated"] is True
    assert body["processing_time_seconds"] >= 0
    assert directory.activation_sizes == [count]
    assert len(mutation_calls(directory, "PATCH")) == 1
    assert len(directory.calls) == count + 1
    assert {json.loads(r.content)["creation_batch_id"] for r in mutation_calls(directory, "POST")} == {body["batch_id"]}
    assert [r["row"] for r in body["hospitals"]] == list(range(1, count + 1))
    assert all(r["status"] == "created_and_activated" and r["hospital_id"] for r in body["hospitals"])
    activation_wait.assert_not_awaited()


@pytest.mark.parametrize("content,status", [
    (b"name,address\nGood,Road\nBad,\n", 422), (csv_rows(21), 422),
    (b"x" * (MAX_FILE_BYTES + 1), 413), (b"", 422),
])
def test_validation_never_calls_upstream(directory, upload, content, status):
    assert upload(directory, content).status_code == status
    assert directory.calls == []


def test_optional_phone_is_json_null(directory, upload):
    assert upload(directory, b"name,address\nA,Road\n").status_code == 200
    assert json.loads(directory.calls[0].content)["phone"] is None


def test_csv_error_uses_documented_validation_shape_and_record_number(directory, upload):
    response = upload(directory, b"name,address\nGood,Road\nBad,\n")
    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["body", "file", "row", 2]
    assert error["type"] == "value_error.csv" and error["msg"]
    assert not directory.calls


def test_partial_rejection_finishes_other_rows_without_activation_or_cleanup(directory, upload):
    directory.create_override = lambda request, data: httpx.Response(422) if data["name"] == "Hospital1" else None
    response = upload(directory, csv_rows(3))
    assert response.status_code == 502
    body = response.json()
    assert_counts(body, 2, 1, 0)
    assert body["batch_activated"] is False
    assert [r["status"] for r in body["hospitals"]] == ["created_inactive", "creation_failed", "created_inactive"]
    assert len(directory.records) == 2
    assert [r.method for r in directory.calls] == ["POST"] * 3


@pytest.mark.parametrize("status,expected_status,unknown", [(400, 502, 0), (429, 502, 0), (500, 502, 1), (503, 502, 1), (408, 504, 1), (504, 504, 1), (307, 502, 1)])
def test_creation_errors_are_not_retried(directory, upload, status, expected_status, unknown):
    directory.create_override = lambda request, data: httpx.Response(status, headers={"Location": "https://unexpected.test"})
    response = upload(directory)
    assert response.status_code == expected_status
    assert_counts(response.json(), 0, 1 - unknown, unknown)
    assert len(directory.calls) == 1


@pytest.mark.parametrize("exception,code", [(httpx.ReadTimeout("lost"), 504), (httpx.ConnectError("lost"), 502), (httpx.RemoteProtocolError("lost"), 502)])
def test_transport_errors_are_uncertain(directory, upload, exception, code):
    def fail(request, data):
        raise exception
    directory.create_override = fail
    response = upload(directory)
    assert response.status_code == code
    assert_counts(response.json(), 0, 0, 1)
    assert response.json()["hospitals"][0]["status"] == "creation_unknown"
    assert len(directory.calls) == 1


@pytest.mark.parametrize("body", [{}, [], {"id": True}, {"id": "1"}, {"id": 0}, {"id": 1, "active": False, "creation_batch_id": str(uuid4())}])
def test_unusable_successful_creation_is_uncertain(directory, upload, body):
    directory.create_override = lambda request, data: httpx.Response(200, json=body)
    response = upload(directory)
    assert response.status_code == 502
    assert_counts(response.json(), 0, 0, 1)
    assert len(directory.calls) == 1


def test_non_json_creation_success_is_uncertain(directory, upload):
    directory.create_override = lambda request, data: httpx.Response(200, content=b"not-json")
    assert_counts(upload(directory).json(), 0, 0, 1)
    assert len(directory.calls) == 1


def test_already_active_creation_response_does_not_trigger_activation(directory, upload):
    directory.create_override = lambda request, data: httpx.Response(200, json={**data, "id": 1, "active": True})
    response = upload(directory)
    assert response.status_code == 502 and response.json()["batch_activated"] is False
    assert not mutation_calls(directory, "PATCH")


def test_duplicate_upstream_ids_prevent_activation(directory, upload):
    directory.create_override = lambda request, data: httpx.Response(200, json={**data, "id": 1, "active": False})
    response = upload(directory, csv_rows(2))
    assert_counts(response.json(), 1, 0, 1)
    assert not mutation_calls(directory, "PATCH")


@pytest.mark.parametrize("mode", ["count_mismatch", "missing_count", "boolean_count", "malformed_json", "already_active", "server_error", "timeout", "transport_error"])
def test_uncertain_activation_recovers_from_exact_active_lookup(directory, upload, mode, activation_wait):
    def activate(request, records):
        for record in records:
            record["active"] = True
        if mode == "timeout":
            raise httpx.ReadTimeout("response lost")
        if mode == "transport_error":
            raise httpx.ConnectError("response lost")
        if mode == "malformed_json":
            return httpx.Response(200, content=b"oops")
        status = 400 if mode == "already_active" else 500 if mode == "server_error" else 200
        count = 99 if mode == "count_mismatch" else True
        return httpx.Response(status, json={} if mode == "missing_count" else {"activated_count": count})
    directory.activation_override = activate
    response = upload(directory, csv_rows(2))
    assert response.status_code == 200 and response.json()["batch_activated"] is True
    assert_counts(response.json(), 2, 0, 0)
    assert [r.method for r in directory.calls] == ["POST", "POST", "PATCH", "GET"]
    if mode in {"server_error", "timeout", "transport_error"}:
        activation_wait.assert_awaited_once_with(0.5)
    else:
        activation_wait.assert_not_awaited()


@pytest.mark.parametrize("mode", ["inactive", "mixed", "missing_record", "extra_record", "duplicate_ids", "wrong_batch", "invalid_boolean", "malformed_json", "lookup_error", "missing_batch", "timeout"])
def test_failed_activation_lookup_states(directory, upload, mode):
    directory.activation_override = lambda request, records: httpx.Response(500)
    def lookup(request, records):
        data = [dict(record) for record in records]
        if mode == "mixed":
            data[0]["active"] = True
        elif mode == "missing_record":
            data.pop()
        elif mode == "extra_record":
            data.append({**data[0], "id": 999})
        elif mode == "duplicate_ids":
            data[1]["id"] = data[0]["id"]
        elif mode == "wrong_batch":
            data[0]["creation_batch_id"] = str(uuid4())
        elif mode == "invalid_boolean":
            data[0]["active"] = "false"
        elif mode == "malformed_json":
            return httpx.Response(200, content=b"bad")
        elif mode == "lookup_error":
            return httpx.Response(503)
        elif mode == "missing_batch":
            return httpx.Response(404)
        elif mode == "timeout":
            raise httpx.ReadTimeout("lost")
        return httpx.Response(200, json=data)
    directory.lookup_override = lookup
    response = upload(directory, csv_rows(2))
    body = response.json()
    assert response.status_code == (504 if mode == "timeout" else 502)
    assert body["batch_activated"] is (False if mode in {"inactive", "missing_batch"} else None)
    assert_counts(body, 2, 0, 0)
    assert body["activation_error"]
    expected_attempts = 2 if mode == "inactive" else 1
    assert len(mutation_calls(directory, "PATCH")) == expected_attempts
    assert len([r for r in directory.calls if r.method == "GET"]) == expected_attempts


def test_request_deadline_applies_with_mock_transport(directory, upload):
    directory.delays["Hospital"] = 0.05
    response = upload(directory, timeout=0.001)
    assert response.status_code == 504
    assert len(directory.calls) == 1


def test_results_keep_csv_order_despite_completion_order(directory, upload):
    directory.delays = {"Hospital0": 0.03, "Hospital1": 0.01}
    body = upload(directory, csv_rows(3)).json()
    assert directory.finish_order[0] == "Hospital2"
    assert [r["name"] for r in body["hospitals"]] == ["Hospital0", "Hospital1", "Hospital2"]


def test_global_concurrency_limit_for_overlapping_uploads(directory):
    async def scenario():
        prefixes = ["A", "B", "C", "D", "E"]
        directory.delays = {f"{prefix}{i}": 0.005 for prefix in prefixes for i in range(20)}
        app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(directory))
        async with app.router.lifespan_context(app):
            api = app.state.hospital_api
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app.test") as client:
                results = await asyncio.gather(*[
                    client.post("/hospitals/bulk", files={"file": ("h.csv", csv_rows(20, prefix))})
                    for prefix in prefixes
                ])
            assert all(r.status_code == 200 for r in results)
            assert directory.peak == 20
            assert directory.activation_sizes == [20] * 5
            assert not api.client.is_closed
        assert api.client.is_closed
    asyncio.run(scenario())


def test_health_docs_root_and_missing_upload_make_no_upstream_calls(directory):
    async def scenario():
        async with app_client(directory) as client:
            assert (await client.get("/health")).json() == {"status": "OK"}
            assert (await client.get("/", follow_redirects=False)).headers["location"] == "/docs"
            assert (await client.get("/docs")).status_code == 200
            assert (await client.post("/hospitals/bulk")).status_code == 422
            schema = (await client.get("/openapi.json")).json()
            assert set(schema["paths"]["/hospitals/bulk"]["post"]["responses"]) >= {"200", "413", "422", "502", "504"}
    asyncio.run(scenario())
    assert not directory.calls


@pytest.mark.parametrize("kwargs", [{"concurrency": 0}, {"timeout_seconds": 0}, {"timeout_seconds": float("nan")}, {"base_url": "file:///tmp"}, {"base_url": "https://user:secret@example.com"}])
def test_invalid_settings_fail_fast(kwargs):
    with pytest.raises(ValueError):
        Settings(**kwargs)

"""Live-tool ownership and cleanup failures simulated entirely with mocked services."""
import asyncio
import json
from uuid import uuid4

import httpx
import pytest

from app.main import create_app
from app.upstream import Settings
from scripts.live_smoke import cleanup_owned, exercise


def test_live_harness_success_with_mocked_services_and_verified_cleanup(directory, tmp_path):
    async def scenario():
        app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(directory))
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app.test/") as app_client:
                async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as upstream:
                    state = await exercise(app_client, upstream, tmp_path / "ledger.json")
                    assert state["smoke_passed"] and state["cleanup_verified"]
        assert not directory.records
        assert len([r for r in directory.calls if r.method == "DELETE"]) == 1
    asyncio.run(scenario())


def test_failed_smoke_discovers_partial_batch_by_prefix_and_cleans_it(directory, tmp_path):
    async def scenario():
        async def failing_app(request):
            if request.url.path == "/health":
                return httpx.Response(200)
            text = request.content.decode()
            prefix = text.split("PARIBUS-SMOKE-")[1].split("one")[0]
            record = {"id": 1, "name": "PARIBUS-SMOKE-" + prefix + "one", "address": "Road", "active": False, "creation_batch_id": str(uuid4())}
            directory.records[1] = record
            return httpx.Response(502, json={"error": "lost batch response"})
        async with httpx.AsyncClient(transport=httpx.MockTransport(failing_app), base_url="http://app.test/") as app_client:
            async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as upstream:
                with pytest.raises(RuntimeError, match="Smoke or cleanup failed"):
                    await exercise(app_client, upstream, tmp_path / "ledger.json")
        state = json.loads((tmp_path / "ledger.json").read_text())
        assert not state["smoke_passed"] and state["absence_verified"]
        assert not state["cleanup_verified"]  # The upload did not return a usable report.
        assert not directory.records
    asyncio.run(scenario())


def test_cleanup_failure_is_reported_and_preserves_ownership(directory, tmp_path):
    async def scenario():
        async def failed(request):
            return httpx.Response(503)
        async with httpx.AsyncClient(transport=httpx.MockTransport(failed), base_url="http://app.test/") as app_client:
            async with httpx.AsyncClient(transport=httpx.MockTransport(failed), base_url="https://directory.test/") as upstream:
                with pytest.raises(RuntimeError):
                    await exercise(app_client, upstream, tmp_path / "ledger.json")
        state = json.loads((tmp_path / "ledger.json").read_text())
        assert not state["cleanup_verified"] and state["cleanup_error"]
        assert state["prefix"].startswith("PARIBUS-SMOKE-")
    asyncio.run(scenario())


def test_cleanup_rejects_non_unique_prefix(directory):
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as client:
            with pytest.raises(ValueError, match="Refusing"):
                await cleanup_owned(client, "PARIBUS-SMOKE-", set())
        assert not directory.calls
    asyncio.run(scenario())


def test_lost_app_response_never_claims_complete_cleanup(directory, tmp_path):
    async def scenario():
        async def lost(request):
            if request.url.path == "/health":
                return httpx.Response(200)
            raise httpx.ReadTimeout("response lost")
        async with httpx.AsyncClient(transport=httpx.MockTransport(lost), base_url="http://app.test/") as app_client:
            async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as upstream:
                with pytest.raises(RuntimeError):
                    await exercise(app_client, upstream, tmp_path / "ledger.json")
        state = json.loads((tmp_path / "ledger.json").read_text())
        assert state["absence_verified"] and not state["cleanup_verified"]
    asyncio.run(scenario())


@pytest.mark.parametrize("partially_created", [False, True])
def test_cancelled_upload_cleans_visible_records_without_claiming_complete_cleanup(directory, tmp_path, partially_created):
    async def scenario():
        ledger = tmp_path / "ledger.json"
        uploading = asyncio.Event()

        async def blocked_app(request):
            if request.url.path == "/health":
                return httpx.Response(200)
            ownership = json.loads(ledger.read_text())
            assert not ownership["cleanup_verified"]
            if partially_created:
                directory.records[1] = {
                    "id": 1, "name": ownership["prefix"] + "one",
                    "creation_batch_id": str(uuid4()), "active": False,
                }
            uploading.set()
            await asyncio.Future()

        async with httpx.AsyncClient(transport=httpx.MockTransport(blocked_app), base_url="http://app.test/") as app_client:
            async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as upstream:
                task = asyncio.create_task(exercise(app_client, upstream, ledger))
                try:
                    await asyncio.wait_for(uploading.wait(), timeout=1)
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(task, timeout=1)
                finally:
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

        state = json.loads(ledger.read_text())
        assert state["absence_verified"] and not state["cleanup_verified"]
        assert state["smoke_passed"] is False
        assert "cancel" in state["error"].lower()
        assert "late writes" in state["cleanup_error"]
        assert state["prefix"].startswith("PARIBUS-SMOKE-")
        assert len(state["batch_ids"]) == int(partially_created)
        assert not directory.records
        assert len([r for r in directory.calls if r.method == "DELETE"]) == int(partially_created)

    asyncio.run(scenario())


def test_mixed_batch_deletes_only_owned_record_and_accepts_204(directory):
    async def scenario():
        batch = str(uuid4())
        prefix = f"PARIBUS-SMOKE-{uuid4()}-"
        directory.records = {
            1: {"id": 1, "name": prefix + "own", "creation_batch_id": batch},
            2: {"id": 2, "name": "Another person's record", "creation_batch_id": batch},
        }
        async with httpx.AsyncClient(transport=httpx.MockTransport(directory), base_url="https://directory.test/") as client:
            await cleanup_owned(client, prefix, {batch})
        assert set(directory.records) == {2}
        deletions = [r for r in directory.calls if r.method == "DELETE"]
        assert len(deletions) == 1 and deletions[0].url.path == "/hospitals/1"
    asyncio.run(scenario())

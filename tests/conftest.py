"""Offline directory doubles and application fixtures; mutation behavior is controlled per test."""
import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest

from app.main import create_app
from app.upstream import Settings


class Directory:
    """Stateful mock directory with explicit fault overrides and observable concurrency."""
    def __init__(self):
        """Start isolated records, call history and override hooks for one test."""
        self.records = {}
        self.calls = []
        self.finish_order = []
        self.active = 0
        self.peak = 0
        self.delays = {}
        self.create_override = None
        self.activation_override = None
        self.lookup_override = None
        self.activation_sizes = []

    async def __call__(self, request):
        """Track in-flight mocked requests and always return their concurrency slot."""
        self.calls.append(request)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            return await self.handle(request)
        finally:
            self.active -= 1

    async def handle(self, request):
        """Model the tested directory contract without a network connection."""
        path = request.url.path
        if request.method == "POST":
            data = json.loads(request.content)
            await asyncio.sleep(self.delays.get(data["name"], 0))
            if self.create_override:
                override = self.create_override(request, data)
                if override is not None:
                    return override
            record = {**data, "id": len(self.records) + 1, "active": False}
            self.records[record["id"]] = record
            self.finish_order.append(data["name"])
            return httpx.Response(200, json=record)
        if "/batch/" in path:
            batch_id = path.split("/")[3]
            records = [r for r in self.records.values() if r["creation_batch_id"] == batch_id]
            if request.method == "PATCH":
                self.activation_sizes.append(len(records))
                if self.activation_override:
                    return self.activation_override(request, records)
                for record in records:
                    record["active"] = True
                return httpx.Response(200, json={"activated_count": len(records)})
            if request.method == "DELETE":
                for record in records:
                    del self.records[record["id"]]
                return httpx.Response(200, json={"deleted_count": len(records)}) if records else httpx.Response(404)
            if self.lookup_override:
                return self.lookup_override(request, records)
            return httpx.Response(200, json=records) if records else httpx.Response(404)
        if path == "/hospitals/" and request.method == "GET":
            return httpx.Response(200, json=list(self.records.values()))
        if path.startswith("/hospitals/"):
            record_id = int(path.rsplit("/", 1)[1])
            if request.method == "DELETE" and record_id in self.records:
                del self.records[record_id]
                return httpx.Response(204)
            if request.method == "GET" and record_id in self.records:
                return httpx.Response(200, json=self.records[record_id])
        if path == "/health":
            return httpx.Response(200, json={"status": "OK"})
        return httpx.Response(404)


@pytest.fixture
def directory():
    """Give each test a fresh directory so synthetic records never leak between cases."""
    return Directory()


@pytest.fixture(autouse=True)
def activation_wait(monkeypatch):
    """Replace only activation backoff; leave real event-loop scheduling intact elsewhere."""
    wait = AsyncMock()
    # Patch the activation module's sleep, preserving real asyncio scheduling elsewhere.
    monkeypatch.setattr("app.bulk.sleep", wait)
    return wait


@pytest.fixture
def upload():
    """Provide a short synchronous wrapper around one isolated asynchronous upload scenario."""
    def send(directory, content=b"name,address,phone\nHospital,Test Road,+001\n", timeout=60, *, path="/hospitals/bulk"):
        """Build a fresh app/client execution for the requested file, route and timeout."""
        async def scenario():
            """Send one multipart request through the ASGI app and close its lifespan afterward."""
            async with app_client(directory, timeout) as client:
                return await client.post(path, files={"file": ("hospitals.csv", content, "text/csv")})
        return asyncio.run(scenario())
    return send


@asynccontextmanager
async def app_client(directory, timeout=60):
    """Own a complete app lifespan and ASGI client backed exclusively by the directory mock."""
    app = create_app(Settings(base_url="https://directory.test", timeout_seconds=timeout), httpx.MockTransport(directory))
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app.test") as client:
            yield client


def csv_rows(count, prefix="Hospital"):
    """Create a deterministic valid CSV with distinct row names and string phone numbers."""
    return ("name,address,phone\n" + "".join(f"{prefix}{i},Road,+00{i}\n" for i in range(count))).encode()

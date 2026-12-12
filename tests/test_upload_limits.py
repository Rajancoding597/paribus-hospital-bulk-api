"""ASGI-level body and admission checks, proving early rejection and independent upload pools."""
import asyncio

import httpx
import pytest
from starlette import formparsers

from app.csv_upload import MAX_FILE_BYTES
from app.main import create_app
from app.upload_limits import MAX_ACTIVE_UPLOADS, MAX_ACTIVE_VALIDATIONS, MAX_REQUEST_BYTES
from app.upstream import Settings
from tests.conftest import app_client, csv_rows

BOUNDARY = "paribus-test-boundary"
CONTENT_TYPE = f"multipart/form-data; boundary={BOUNDARY}"
FILE_HEADER = (f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="file"; filename="h.csv"\r\n'
               'Content-Type: text/csv\r\n\r\n').encode()
FILE_END = f"\r\n--{BOUNDARY}--\r\n".encode()
CSV = b"name,address\nHospital,Road\n"


@pytest.fixture(params=["/hospitals/bulk", "/hospitals/bulk/validate"])
def upload_path(request):
    return request.param


def capacity(path):
    return MAX_ACTIVE_VALIDATIONS if path.endswith("/validate") else MAX_ACTIVE_UPLOADS


async def blocked_upload(client, started, release, path="/hospitals/bulk"):
    async def body():
        started.set()
        await release.wait()
        yield FILE_HEADER + CSV + FILE_END
    return await client.post(path, content=body(), headers={"Content-Type": CONTENT_TYPE})


@pytest.fixture
def temporary_uploads(monkeypatch):
    files = []
    original = formparsers.SpooledTemporaryFile

    def track(*args, **kwargs):
        file = original(*args, **kwargs)
        files.append(file)
        return file

    monkeypatch.setattr(formparsers, "SpooledTemporaryFile", track)
    return files


def test_each_pool_rejects_excess_before_reading_and_keeps_health_available(directory, upload_path):
    async def scenario():
        release = asyncio.Event()
        limit = capacity(upload_path)
        started = [asyncio.Event() for _ in range(limit)]
        async with app_client(directory) as client:
            tasks = [asyncio.create_task(blocked_upload(client, event, release, upload_path)) for event in started]
            try:
                await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started)), timeout=1)

                async def unread_body():
                    pytest.fail("Busy upload body must not be read.")
                    yield b""

                rejected = await asyncio.wait_for(client.post(
                    upload_path, content=unread_body(), headers={"Content-Type": CONTENT_TYPE},
                ), timeout=1)
                assert rejected.status_code == 503 and rejected.headers["Retry-After"] == "5"
                assert str(limit) in rejected.json()["detail"]
                assert not directory.calls
                assert (await client.get("/health")).status_code == 200
                assert (await client.get("/docs")).status_code == 200
            finally:
                release.set()
                results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
            assert all(response.status_code == 200 for response in results)
            next_upload = await client.post(upload_path, files={"file": ("h.csv", CSV)})
            assert next_upload.status_code == 200
            if upload_path.endswith("/validate"):
                assert not directory.calls
    asyncio.run(scenario())


def test_cancelled_upload_frees_capacity(directory, upload_path):
    async def scenario():
        release = asyncio.Event()
        limit = capacity(upload_path)
        started = [asyncio.Event() for _ in range(limit + 1)]
        async with app_client(directory) as client:
            tasks = [asyncio.create_task(blocked_upload(client, event, release, upload_path)) for event in started[:limit]]
            try:
                await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started[:limit])), timeout=1)
                tasks[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[0]
                tasks.append(asyncio.create_task(blocked_upload(client, started[limit], release, upload_path)))
                await asyncio.wait_for(started[limit].wait(), timeout=1)
                assert (await client.post(upload_path, files={"file": ("h.csv", CSV)})).status_code == 503
                assert not directory.calls
            finally:
                release.set()
                results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=1)
            assert all(response.status_code == 200 for response in results[1:])
            if upload_path.endswith("/validate"):
                assert not directory.calls
    asyncio.run(scenario())


def test_full_pool_does_not_block_the_other_endpoint(directory, upload_path):
    async def scenario():
        release = asyncio.Event()
        started = [asyncio.Event() for _ in range(capacity(upload_path))]
        other_path = "/hospitals/bulk" if upload_path.endswith("/validate") else "/hospitals/bulk/validate"
        async with app_client(directory) as client:
            tasks = [asyncio.create_task(blocked_upload(client, event, release, upload_path)) for event in started]
            try:
                await asyncio.wait_for(asyncio.gather(*(event.wait() for event in started)), timeout=1)
                assert not directory.calls
                response = await asyncio.wait_for(client.post(other_path, files={"file": ("h.csv", CSV)}), timeout=1)
                assert response.status_code == 200
                if other_path.endswith("/validate"):
                    assert not directory.calls
                else:
                    assert [r.method for r in directory.calls] == ["POST", "PATCH"]
                assert (await client.post(upload_path, files={"file": ("h.csv", CSV)})).status_code == 503
            finally:
                release.set()
                results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
            assert all(r.status_code == 200 for r in results)
    asyncio.run(scenario())


def test_validation_runs_while_five_twenty_row_uploads_wait_for_upstream(directory):
    async def scenario():
        release = asyncio.Event()
        saturated = asyncio.Event()
        started_calls = 0

        async def blocked_directory(request):
            nonlocal started_calls
            if request.method == "POST":
                started_calls += 1
                if started_calls == 20:
                    saturated.set()
                await release.wait()
            return await directory(request)

        async with app_client(blocked_directory) as client:
            tasks = [asyncio.create_task(client.post("/hospitals/bulk", files={"file": ("h.csv", csv_rows(20, f"B{i}-"))}))
                     for i in range(5)]
            try:
                await asyncio.wait_for(saturated.wait(), timeout=1)
                assert (await client.post("/hospitals/bulk", files={"file": ("h.csv", CSV)})).status_code == 503
                response = await asyncio.wait_for(client.post("/hospitals/bulk/validate", files={"file": ("h.csv", csv_rows(20))}), timeout=1)
                assert response.status_code == 200 and response.json()["total_hospitals"] == 20
                assert started_calls == 20 and not directory.calls
            finally:
                release.set()
                results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
            assert all(r.status_code == 200 for r in results)
            assert len([r for r in directory.calls if r.method == "POST"]) == 100
    asyncio.run(scenario())


@pytest.mark.parametrize("kind,status", [("csv", 422), ("multipart", 400), ("missing", 422), ("size", 413), ("upstream", 502)])
def test_slots_are_released_after_errors(directory, kind, status):
    async def scenario():
        if kind == "upstream":
            directory.create_override = lambda request, data: httpx.Response(500)
        async with app_client(directory) as client:
            for _ in range(6):
                if kind == "multipart":
                    response = await client.post("/hospitals/bulk", content=b"bad", headers={"Content-Type": "multipart/form-data"})
                elif kind == "missing":
                    response = await client.post("/hospitals/bulk")
                else:
                    content = b"name,address\nBad,\n" if kind == "csv" else b"x" * (MAX_REQUEST_BYTES + 1) if kind == "size" else CSV
                    response = await client.post("/hospitals/bulk", files={"file": ("h.csv", content)})
                assert response.status_code == status
            if kind != "upstream":
                assert not directory.calls
            directory.create_override = None
            assert (await client.post("/hospitals/bulk", files={"file": ("h.csv", CSV)})).status_code == 200
    asyncio.run(scenario())


def test_slot_is_released_after_unhandled_application_error(directory):
    async def scenario():
        def crash(request, data):
            raise RuntimeError("unexpected application failure")
        directory.create_override = crash
        app = create_app(Settings(base_url="https://directory.test"), httpx.MockTransport(directory))
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app, raise_app_exceptions=False), base_url="http://app.test") as client:
                for _ in range(6):
                    assert (await client.post("/hospitals/bulk", files={"file": ("h.csv", CSV)})).status_code == 500
                directory.create_override = None
                assert (await client.post("/hospitals/bulk", files={"file": ("h.csv", CSV)})).status_code == 200
    asyncio.run(scenario())


def test_oversized_content_length_rejected_without_reading_or_spooling(directory, temporary_uploads, upload_path):
    async def scenario():
        async def unread_body():
            pytest.fail("Oversized declared body must not be read.")
            yield b""
        async with app_client(directory) as client:
            response = await client.post(upload_path, content=unread_body(), headers={
                "Content-Type": CONTENT_TYPE, "Content-Length": str(MAX_REQUEST_BYTES + 1),
            })
        assert response.status_code == 413
        assert not temporary_uploads and not directory.calls
    asyncio.run(scenario())


@pytest.mark.parametrize("declared_length", [None, "1"])
def test_streamed_body_limit_counts_actual_bytes_and_closes_temporary_files(directory, temporary_uploads, declared_length, upload_path):
    async def scenario():
        chunks_read = []

        async def body():
            chunks_read.append(1)
            yield FILE_HEADER + b"x" * (MAX_REQUEST_BYTES // 2)
            chunks_read.append(2)
            yield b"x" * (MAX_REQUEST_BYTES // 2 + 1)
            pytest.fail("Body must stop being read once the size limit is exceeded.")

        headers = {"Content-Type": CONTENT_TYPE}
        if declared_length is not None:
            headers["Content-Length"] = declared_length
        async with app_client(directory) as client:
            response = await client.post(upload_path, content=body(), headers=headers)
        assert response.status_code == 413 and chunks_read == [1, 2]
        assert temporary_uploads and all(file.closed for file in temporary_uploads)
        assert not directory.calls
    asyncio.run(scenario())


@pytest.mark.parametrize("second_field", ["file", "other_file"])
def test_second_file_rejected_at_headers_before_reading_its_contents(directory, temporary_uploads, second_field, upload_path):
    async def scenario():
        async def body():
            yield (FILE_HEADER + CSV + f'\r\n--{BOUNDARY}\r\nContent-Disposition: form-data; name="{second_field}"; filename="second.csv"\r\nContent-Type: text/csv\r\n\r\n'.encode())
            pytest.fail("The second file contents must not be read.")
        async with app_client(directory) as client:
            response = await client.post(upload_path, content=body(), headers={"Content-Type": CONTENT_TYPE})
        assert response.status_code == 400
        assert len(temporary_uploads) == 1 and temporary_uploads[0].closed
        assert not directory.calls
    asyncio.run(scenario())


def test_extra_form_fields_are_rejected(directory, upload_path):
    async def scenario():
        async with app_client(directory) as client:
            response = await client.post(upload_path, files={"file": ("h.csv", CSV)}, data={"extra": "not part of this API"})
        assert response.status_code == 400 and not directory.calls
    asyncio.run(scenario())


def csv_at_file_limit():
    header = b"name,address,extra\n"
    padding, remainder = divmod(MAX_FILE_BYTES - len(header) - 20 * len(b"H,R,\n"), 20)
    return header + b"".join(b"H,R," + b"x" * (padding + (i < remainder)) + b"\n" for i in range(20))


def test_exact_file_limit_is_accepted_with_multipart_overhead(directory, upload, upload_path):
    content = csv_at_file_limit()
    assert len(content) == MAX_FILE_BYTES
    response = upload(directory, content, path=upload_path)
    assert response.status_code == 200 and response.json()["total_hospitals"] == 20
    if upload_path.endswith("/validate"):
        assert not directory.calls


def test_file_limit_is_checked_separately_from_total_body_limit(directory, upload, upload_path):
    response = upload(directory, csv_at_file_limit() + b"x", path=upload_path)
    assert response.status_code == 413 and not directory.calls

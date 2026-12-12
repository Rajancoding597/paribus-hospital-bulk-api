"""HTTP contracts and application lifecycle; processing rules live in bulk.py and jobs.py."""
import time
from contextlib import asynccontextmanager
from uuid import UUID

import httpx
from fastapi import FastAPI, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse, PlainTextResponse, RedirectResponse

from app.csv_upload import MAX_FILE_BYTES, InvalidCSV, parse_csv
from app.jobs import JobManager, ResumeRejected
from app.models import BatchReport, BulkAccepted, CSVValidationReport, HospitalRow, JobProgress
from app.upload_limits import MAX_ACTIVE_UPLOADS, MAX_ACTIVE_VALIDATIONS, MAX_REQUEST_BYTES, UPLOAD_FORM_LIMITS, UploadAdmissionMiddleware
from app.upstream import HospitalAPI, Settings


UPLOAD_ERROR_RESPONSES = {
    400: {"description": "Malformed multipart form, multiple files, or extra text fields"},
    413: {"description": "File exceeds 1 MiB or total body exceeds 1 MiB + 64 KiB"},
    503: {"description": "This endpoint's concurrent upload limit is reached; retry later", "headers": {
        "Retry-After": {"description": "Suggested retry delay in seconds", "schema": {"type": "integer", "example": 5}},
    }},
}

ACCEPTED_RESPONSE = {
    "model": BulkAccepted, "description": "Background processing accepted; poll status_url",
    "headers": {"Location": {"description": "Relative polling URL", "schema": {"type": "string"}}},
}


def accepted_response(batch_id: UUID) -> JSONResponse:
    """Build the shared 202 payload and Location header for uploads and resumes."""
    url = f"/hospitals/bulk/{batch_id}"
    accepted = BulkAccepted(batch_id=batch_id, status_url=url)
    return JSONResponse(accepted.model_dump(mode="json"), status_code=202, headers={"Location": url})


async def read_csv_upload(file: UploadFile) -> list[HospitalRow]:
    """Read at most the file limit plus one byte, close the upload, and map parser errors to 422."""
    try:
        content = await file.read(MAX_FILE_BYTES + 1)
    finally:
        await file.close()
    if len(content) > MAX_FILE_BYTES:
        raise HTTPException(413, detail="File content exceeds 1 MiB.")
    try:
        return parse_csv(content)
    except InvalidCSV as exc:
        location = ["body", "file"]
        if exc.detail["row"] is not None:
            location += ["row", exc.detail["row"]]
        raise HTTPException(422, detail=[{
            "loc": location, "msg": exc.detail["message"], "type": "value_error.csv",
        }]) from exc


def create_app(settings: Settings | None = None, transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    """Assemble routes and independent admission pools; inject a transport for offline tests."""
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        """Share one pooled upstream client and drain jobs before that client closes."""
        config = settings or Settings.from_env()
        async with httpx.AsyncClient(
            base_url=config.base_url.rstrip("/") + "/",
            timeout=httpx.Timeout(config.timeout_seconds, connect=min(10.0, config.timeout_seconds),
                                  write=min(10.0, config.timeout_seconds), pool=min(10.0, config.timeout_seconds)),
            limits=httpx.Limits(max_connections=config.concurrency, max_keepalive_connections=config.concurrency),
            follow_redirects=False,
            transport=transport,
        ) as client:
            app.state.hospital_api = HospitalAPI(client, config)
            app.state.jobs = JobManager(app.state.hospital_api)
            try:
                yield
            finally:
                await app.state.jobs.close()

    app = FastAPI(
        title="Hospital Bulk Processing API", version="1.0.0", lifespan=lifespan,
        max_body_size=MAX_REQUEST_BYTES,
        description="Upload 1–20 hospitals as CSV. Requests wait for the final report by default; "
                    "use ?wait=false for a 202 response and poll its status URL once per second. "
                    "Progress history is in memory for up to 30 minutes and 100 finished jobs; restart loses it. "
                    "The validation endpoint checks and normalizes CSV without upstream calls. "
                    f"Independent limits allow {MAX_ACTIVE_UPLOADS} bulk uploads and {MAX_ACTIVE_VALIDATIONS} CSV validations at once; excess requests receive 503. "
                    "Send one file, at most 1 MiB; the total multipart body is limited to 1 MiB + 64 KiB. "
                    "Incomplete batches are retained without activation. Creation requests are never automatically retried. "
                    "Explicit resume can retry confirmed HTTP 429 rejections or recover activation in the same batch. "
                    "Activation may retry once after a transient failure and a verified inactive batch lookup. "
                    "The first transient activation failure waits 500 ms before that lookup.",
    )
    app.add_middleware(UploadAdmissionMiddleware, path="/hospitals/bulk",
                       limit=MAX_ACTIVE_UPLOADS, label="bulk CSV uploads")
    app.add_middleware(UploadAdmissionMiddleware, path="/hospitals/bulk/validate",
                       limit=MAX_ACTIVE_VALIDATIONS, label="CSV validations")

    @app.get("/", include_in_schema=False)
    async def root():
        """Send a browser visiting the service root to the interactive API documentation."""
        return RedirectResponse("/docs")

    @app.get("/health", tags=["Health"])
    async def health():
        """Check that this process responds without contacting the hospital directory."""
        return {"status": "OK"}

    @app.post("/hospitals/bulk/validate", response_model=CSVValidationReport, tags=["Hospitals"],
              summary="Validate CSV without creating hospitals", form_limits=UPLOAD_FORM_LIMITS,
              responses=UPLOAD_ERROR_RESPONSES)
    async def validate_upload(file: UploadFile):
        """Return normalized CSV rows without creating a job or calling the upstream API."""
        rows = await read_csv_upload(file)
        return CSVValidationReport(total_hospitals=len(rows), hospitals=rows)

    @app.get("/hospitals/bulk/{batch_id}", response_model=JobProgress, tags=["Hospitals"],
             summary="Poll batch progress and its final report",
             description="Poll once per second and stop at succeeded, failed, or cancelled. "
                         "Completed rows include rejected and uncertain creations; activation is a separate phase. "
                         "An accepted resume increments attempt, moves retry rows back to pending, and enters verifying. "
                         "HTTP 200 means the snapshot was retrieved; inspect status and result_http_status for the batch outcome. "
                         "Polling never calls the upstream API. History is in memory, expires after 30 minutes, "
                         "and retains at most 100 finished jobs; restart loses it.",
             responses={
                 200: {"headers": {"Cache-Control": {"schema": {"type": "string", "example": "no-store"}}}},
                 404: {"description": "Unknown, expired, or evicted batch"},
             })
    async def job_progress(batch_id: UUID, request: Request, response: Response):
        """Return a detached, uncached snapshot; expired or unknown batches are not recoverable."""
        response.headers["Cache-Control"] = "no-store"
        progress = request.app.state.jobs.get(batch_id)
        if progress is None:
            raise HTTPException(404, detail="Batch progress not found or expired.",
                                headers={"Cache-Control": "no-store"})
        return progress

    @app.post("/hospitals/bulk", response_model=BatchReport, tags=["Hospitals"],
              form_limits=UPLOAD_FORM_LIMITS, responses={
        **UPLOAD_ERROR_RESPONSES,
        202: ACCEPTED_RESPONSE,
        200: {"description": "All hospitals created and the batch activated", "content": {"application/json": {"example": {
            "batch_id": "550e8400-e29b-41d4-a716-446655440000", "total_hospitals": 1,
            "processed_hospitals": 1, "failed_hospitals": 0, "unknown_hospitals": 0,
            "processing_time_seconds": 5.6, "batch_activated": True, "activation_error": None,
            "hospitals": [{"row": 1, "name": "Synthetic Hospital", "hospital_id": 101,
                           "status": "created_and_activated", "error": None}],
        }}}},
        502: {"model": BatchReport, "description": "Upstream processing or protocol failure"},
        504: {"model": BatchReport, "description": "Unresolved upstream timeout"},
    })
    async def bulk_upload(
        file: UploadFile, request: Request, response: Response,
        wait: bool = Query(True, description="Wait for the existing final report. False returns 202 after validation and starts a background job."),
    ):
        """Validate once, then either await the owned job or return its polling URL immediately."""
        start = time.perf_counter()
        rows = await read_csv_upload(file)
        # The job keeps admission ownership after a 202; synchronous cancellation still propagates.
        job, task = request.app.state.jobs.submit(rows, start, request.state.upload_lease)
        if not wait:
            return accepted_response(job.progress.batch_id)
        try:
            report, response.status_code = await task
        except Exception:
            return PlainTextResponse("Internal Server Error", status_code=500)
        return report

    @app.post("/hospitals/bulk/{batch_id}/resume", status_code=202, response_model=BulkAccepted,
              tags=["Hospitals"], summary="Safely resume an eligible failed batch",
              description="Send no request body. Only confirmed HTTP 429 creation rejections and activation recovery "
                          "are supported, using original data and the same batch ID. Uncertain creations, permanent "
                          "rejections, cancelled jobs and internal failures are refused. Shares the five bulk slots. "
                          "A 202 accepts a recovery attempt; upstream verification may still block mutations. "
                          "Poll the existing URL; attempt increments and may enter verifying.",
              responses={202: ACCEPTED_RESPONSE, 404: {"description": "Unknown, expired or evicted job"},
                         409: {"description": "Running, successful, unsupported or unsafe batch; detail includes code and message",
                               "content": {"application/json": {"example": {"detail": {
                                   "code": "uncertain_creation", "message": "This batch cannot be resumed safely because one or more hospitals may already have been created.",
                               }}}}},
                         429: {"description": "Stored upstream Retry-After deadline has not elapsed", "headers": {
                             "Retry-After": {"schema": {"type": "integer"}}}},
                         503: UPLOAD_ERROR_RESPONSES[503]})
    async def resume_upload(batch_id: UUID, request: Request):
        """Accept bodyless recovery using retained original data and the existing batch ID."""
        start = time.perf_counter()
        async for chunk in request.stream():
            if chunk:
                raise HTTPException(422, detail={"code": "unexpected_body", "message": "Resume accepts no CSV, corrections, or request body."})
        try:
            job = request.app.state.jobs.resume(batch_id, start, request.state.upload_lease)
        except ResumeRejected as exc:
            headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after is not None else None
            raise HTTPException(exc.status_code, detail={"code": exc.code, "message": str(exc)}, headers=headers) from exc
        return accepted_response(job.progress.batch_id)

    return app


app = create_app()

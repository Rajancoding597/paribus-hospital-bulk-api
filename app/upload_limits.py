"""Reject excess uploads before body reading and retain capacity for background jobs."""
from collections.abc import Callable

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from app.csv_upload import MAX_FILE_BYTES

MAX_ACTIVE_UPLOADS = 5
MAX_ACTIVE_VALIDATIONS = 20
MAX_REQUEST_BYTES = MAX_FILE_BYTES + 64 * 1024  # Room for the multipart envelope.
UPLOAD_FORM_LIMITS = {"max_files": 1, "max_fields": 0}


class AdmissionLease:
    """Release one admission slot only after both its response and its job have finished."""
    def __init__(self, release: Callable[[], None]):
        """Start with response ownership only; attaching a job adds a second completion condition."""
        self._release = release
        self._response_done = False
        self._job_done = True
        self._released = False

    def attach_job(self) -> None:
        """Transfer processing ownership to a job that may outlive the submitting request."""
        self._job_done = False

    def response_finished(self) -> None:
        """Mark response completion without prematurely releasing a running background job."""
        self._response_done = True
        self._finish()

    def job_finished(self) -> None:
        """Mark processing completion while allowing an unfinished response to retain the slot."""
        self._job_done = True
        self._finish()

    def _finish(self) -> None:
        """Return capacity once, regardless of which owner finishes first."""
        if self._response_done and self._job_done and not self._released:
            self._released = True
            self._release()


class UploadAdmissionMiddleware:
    """Maintain one non-queuing admission pool for a route and its related resume requests."""
    def __init__(self, app: ASGIApp, path: str, limit: int, label: str):
        """Create a per-worker pool; validation receives its own middleware instance."""
        self.app = app
        self.path = path
        self.limit = limit
        self.label = label
        # shortcut: per-process admission; coordinate before adding workers/replicas.
        self.active_uploads = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Reserve capacity before the framework reads multipart data; always finish the response lease."""
        path = scope.get("path", "").rstrip("/")
        is_resume = (self.path == "/hospitals/bulk" and path.startswith(self.path + "/")
                     and path.endswith("/resume") and path.count("/") == 4)
        is_upload = (scope["type"] == "http" and scope["method"] == "POST"
                     and (path == self.path or is_resume))
        if not is_upload:
            await self.app(scope, receive, send)
            return
        if self.active_uploads >= self.limit:
            response = JSONResponse(
                {"detail": f"{self.limit} {self.label} are already active. Please retry later."},
                status_code=503, headers={"Retry-After": "5"},
            )
            await response(scope, receive, send)
            return
        # No await between checking capacity and reserving it on this event loop.
        self.active_uploads += 1

        def release():
            """Return the reserved slot after the lease confirms that all owners have finished."""
            self.active_uploads -= 1

        lease = AdmissionLease(release)
        scope.setdefault("state", {})["upload_lease"] = lease
        try:
            await self.app(scope, receive, send)
        finally:
            lease.response_finished()


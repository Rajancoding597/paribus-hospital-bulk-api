"""Validated upstream settings and a shared concurrency/deadline boundary for all HTTP calls."""
import asyncio
import logging
import math
import os
import time
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx

logger = logging.getLogger("uvicorn.error")


@dataclass(frozen=True)
class Settings:
    """Keep deployment defaults explicit and reject unusable configuration at startup."""
    base_url: str = "https://hospital-directory.onrender.com"
    concurrency: int = 20
    timeout_seconds: float = 60.0

    def __post_init__(self):
        """Reject credential-bearing URLs and invalid capacity or timeout values early."""
        url = urlparse(self.base_url)
        if url.scheme not in {"http", "https"} or not url.netloc or url.query or url.fragment or url.username or url.password:
            raise ValueError("HOSPITAL_API_BASE_URL must be an HTTP(S) URL without credentials, query, or fragment.")
        if self.concurrency < 1 or not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("Concurrency and timeout must be positive and finite.")

    @classmethod
    def from_env(cls):
        """Read the three supported deployment overrides without implicitly loading a dotenv file."""
        return cls(
            base_url=os.getenv("HOSPITAL_API_BASE_URL", cls.base_url),
            concurrency=int(os.getenv("UPSTREAM_CONCURRENCY", str(cls.concurrency))),
            timeout_seconds=float(os.getenv("UPSTREAM_TIMEOUT_SECONDS", "60")),
        )


class HospitalAPI:
    """Reuse an HTTPX connection pool while bounding all batches with one outgoing semaphore."""
    def __init__(self, client: httpx.AsyncClient, settings: Settings):
        """Bind the lifespan-owned client and create this worker's shared outgoing capacity."""
        self.client = client
        self.settings = settings
        # shortcut: per-process limit; coordinate externally before using multiple workers/replicas.
        self.slots = asyncio.Semaphore(settings.concurrency)

    async def request(self, method: str, path: str, **kwargs) -> httpx.Response:
        """Send one attempt with a total deadline after acquiring capacity; never replay mutations."""
        async with self.slots:
            start = time.perf_counter()
            outcome = "interrupted"
            try:
                async with asyncio.timeout(self.settings.timeout_seconds):
                    response = await self.client.request(method, path, **kwargs)
                outcome = str(response.status_code)
                return response
            except (TimeoutError, httpx.TimeoutException):
                outcome = "timeout"
                raise
            except httpx.HTTPError:
                outcome = "transport_error"
                raise
            finally:
                logger.info("upstream method=%s path=%s outcome=%s duration=%.3fs", method, path, outcome, time.perf_counter() - start)

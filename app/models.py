"""Normalized CSV rows and public reports, separate from private upstream recovery metadata."""
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt


@dataclass(frozen=True)
class HospitalRow:
    """One normalized data record; row numbers survive concurrency and resume attempts."""
    row: int
    name: str
    address: str
    phone: str | None


class CSVValidationReport(BaseModel):
    """A successful dry validation result; it does not promise upstream acceptance."""
    valid: Literal[True] = True
    total_hospitals: int
    hospitals: list[HospitalRow]


class HospitalResult(BaseModel):
    """Expose a row's confirmed ID, certainty-aware status, and any processing error."""
    row: int
    name: str
    hospital_id: int | None = None
    status: Literal[
        "created_inactive", "creation_failed", "creation_unknown",
        "created_and_activated", "activation_failed", "activation_unknown",
    ]
    error: str | None = None


class BatchReport(BaseModel):
    """Describe the original batch after a completed processing attempt, including partial failures."""
    batch_id: UUID
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    unknown_hospitals: int
    processing_time_seconds: float
    batch_activated: bool | None
    activation_error: str | None = None
    hospitals: list[HospitalResult]


class BulkAccepted(BaseModel):
    """Identify accepted background work and its relative polling URL."""
    batch_id: UUID
    status_url: str = Field(description="Relative URL to poll once per second until a terminal status.")


class JobProgress(BaseModel):
    """Expose phase, attempt, counts, and the latest result without leaking retained retry input."""
    batch_id: UUID
    status: Literal["accepted", "verifying", "creating", "activating", "succeeded", "failed", "cancelled"] = "accepted"
    attempt: int = Field(default=1, description="Initial processing is attempt 1; each accepted resume increments this.")
    total_hospitals: int
    completed_rows: int = Field(default=0, description="Classified rows in this attempt, including retained confirmed creations; not activation progress.")
    pending_rows: int = Field(description="Total minus completed rows; may remain nonzero after cancellation, verification failure, or an internal error.")
    report: BatchReport | None = Field(default=None, description="The existing final report, or null while running, cancelled, or internally failed.")
    result_http_status: int | None = Field(default=None, description="Latest processing attempt's outcome, not the status of this polling request.")
    error: str | None = None


class UpstreamHospital(BaseModel):
    """Strictly validate the upstream fields needed to establish identity and activation state."""
    model_config = ConfigDict(extra="ignore")
    id: StrictInt = Field(gt=0)
    creation_batch_id: UUID
    active: StrictBool

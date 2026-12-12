# API reference

Local base URL: `http://127.0.0.1:8000`. The application currently has no authentication. It uses the supplied directory as its source of hospital records; it is a separate bulk-processing API. [Interactive schema](http://127.0.0.1:8000/docs), [saved OpenAPI contract](openapi.json) and [architecture/flow diagrams](architecture.md) complement this contract.

## Shared upload rules

Both upload endpoints accept `multipart/form-data` with **one required file part named `file`** and no extra files or text fields. A `.csv` filename or MIME type is not proof of valid content; actual bytes are parsed.

| Input | Rule |
| --- | --- |
| Encoding | UTF-8, with optional BOM; quoted commas and Unicode supported |
| Headers | Case-sensitive `name,address` required; `phone` optional; surrounding whitespace trimmed |
| Values | Trimmed name/address must be nonempty; phone remains a string, with blank/omitted phone becoming `null` |
| Records | 1–20 nonempty data records; `row: 1` means the first data record, not the physical file line |
| Extra columns | Named extra columns ignored; duplicate or empty headers rejected |
| Structure | Empty lines ignored; malformed quotes, NULs, or mismatched field counts rejected |
| Sizes | 1 MiB file; 1 MiB + 64 KiB total multipart body; the Python CSV reader also limits individual fields to 131,072 characters |
| Duplicates | Preserved as separate rows; there is no defined hospital identity or upstream deduplication rule |

The explicit twenty-record assignment constraint takes precedence over the illustrative twenty-five-record response in the assignment. Validation finishes before any hospital creation starts.

## POST /hospitals/bulk/validate

**Request:** shared `file` upload; no query parameters. **200 response:**

```json
{"valid":true,"total_hospitals":1,"hospitals":[{"row":1,"name":"Example Hospital","address":"Example Road","phone":null}]}
```

Returns normalized input only. It creates no job, assigns no batch ID, and makes **zero upstream requests**. A valid CSV does not guarantee upstream acceptance later. Has an independent twenty-request admission pool. Errors: `400`, `413`, `422`, `503` as defined below. [Validation flow](architecture.md#validation-flow).

```sh
curl -X POST http://127.0.0.1:8000/hospitals/bulk/validate \
  -F 'file=@samples/hospitals.csv;type=text/csv'
```

## POST /hospitals/bulk

**Request:** shared `file` upload; optional boolean query **`wait`**, default **`true`**. Both modes run the same processor and share five bulk slots.

| Mode | Response |
| --- | --- |
| Omitted `wait` or `wait=true` | Wait for the complete report; `200` success, `502` upstream failure, or `504` unresolved timeout |
| `wait=false` | After validation, schedule processing and return `202 BulkAccepted` with a `Location` header |

```sh
curl -X POST 'http://127.0.0.1:8000/hospitals/bulk?wait=false' \
  -F 'file=@samples/hospitals.csv;type=text/csv'
```

A `202` acknowledges accepted work, not successful creation or activation. It returns:

```json
{"batch_id":"550e8400-e29b-41d4-a716-446655440000","status_url":"/hospitals/bulk/550e8400-e29b-41d4-a716-446655440000"}
```

`Location` equals `status_url`. Poll that relative URL once per second. Background work survives cancellation of its submitting request. Cancellation of a synchronous handler cancels its processing and drains row tasks; already-issued remote writes may still finish. A lost response does not prove failure: blindly resubmitting the CSV creates another batch and may duplicate records. [Upload flow](architecture.md#bulk-upload-flow).

### BatchReport

Example `200` report; the same shape is returned with `502`/`504` for normal processing failures:

```json
{
  "batch_id":"550e8400-e29b-41d4-a716-446655440000",
  "total_hospitals":1,
  "processed_hospitals":1,
  "failed_hospitals":0,
  "unknown_hospitals":0,
  "processing_time_seconds":5.6,
  "batch_activated":true,
  "activation_error":null,
  "hospitals":[{"row":1,"name":"Example Hospital","hospital_id":101,"status":"created_and_activated","error":null}]
}
```

| Field | Meaning |
| --- | --- |
| `batch_id` | Original UUID, sent as `creation_batch_id` on every upstream creation |
| `total_hospitals` | Original CSV record count, unchanged across resume attempts |
| `processed_hospitals` | Confirmed creations, even when activation subsequently fails |
| `failed_hospitals` | Explicit creation rejections |
| `unknown_hospitals` | Uncertain creations, such as a lost response or ambiguous server failure |
| `processing_time_seconds` | Monotonic processing duration; cumulative across resume attempts, excluding the user's wait between them |
| `batch_activated` | `true`: confirmed active; `false`: activation skipped or confirmed unsuccessful; `null`: activation state uncertain |
| `activation_error` | Batch activation explanation or `null` |
| `hospitals` | Results in original CSV order: `row`, `name`, nullable `hospital_id`, `status`, nullable `error` |

`total_hospitals = processed_hospitals + failed_hospitals + unknown_hospitals`.

| Row status | Meaning |
| --- | --- |
| `created_inactive` | Confirmed creation retained without activation because the batch is incomplete |
| `creation_failed` | Explicit rejection; 429 may be eligible for a user-requested resume |
| `creation_unknown` | Hospital may exist; automatic replay and resume are unsafe |
| `created_and_activated` | Creation and batch activation confirmed |
| `activation_failed` | Creation confirmed; activation confirmed unsuccessful |
| `activation_unknown` | Creation confirmed; batch activation cannot be established |

## GET /hospitals/bulk/{batch_id}

**Request:** required UUID path parameter `batch_id`; no body. **200 response:** a snapshot with `Cache-Control: no-store`. Polling makes zero upstream calls and uses neither upload admission pool.

```json
{
  "batch_id":"550e8400-e29b-41d4-a716-446655440000",
  "status":"creating","attempt":1,"total_hospitals":20,
  "completed_rows":8,"pending_rows":12,
  "report":null,"result_http_status":null,"error":null
}
```

| Field | Meaning |
| --- | --- |
| `status` | `accepted`, `verifying` (resume), `creating`, `activating`, or terminal `succeeded` / `failed` / `cancelled` |
| `attempt` | Starts at 1; increments once for each accepted resume |
| `completed_rows`, `pending_rows` | Classified creation outcomes, including failures and uncertainty; always sum to the original total |
| `report` | Latest `BatchReport` after normal processing; `null` while running, cancelled, or internally failed |
| `result_http_status` | Processing outcome (`200`, `502`, `504`, or internal `500`); separate from polling's own `200` |
| `error` | Sanitized cancellation/internal-error message, or resume-verification failure; otherwise `null` |

Completing all rows does not imply activation succeeded. Stop polling at a terminal status and inspect `report` plus `result_http_status`. On resume, retry rows move back to pending while confirmed creations stay completed; counts can decrease between attempts. A failed verification preserves the previous row report and publishes a new `502`/`504` result with an error. Cancellation can leave pending rows without a final report.

Unknown, expired, evicted or restart-lost UUID: **404**; malformed UUID: **422**. Terminal history lasts up to thirty minutes after the latest attempt, with at most one hundred finished jobs. [Polling flow](architecture.md#read-only-flows).

```sh
curl http://127.0.0.1:8000/hospitals/bulk/REPLACE-WITH-RETURNED-BATCH-ID
```

## POST /hospitals/bulk/{batch_id}/resume

**Request:** required UUID `batch_id`; **no body, CSV, corrections, or query options**. **202 response:** the existing `BulkAccepted` shape and `Location`, with the **same UUID and polling URL**. Resume always runs in the background.

```sh
curl -i -X POST http://127.0.0.1:8000/hospitals/bulk/REPLACE-WITH-BATCH-ID/resume
```

Supported: every uncreated row was explicitly rejected with **429**, or all creations are confirmed and only activation needs recovery. For an 18-success/two-rejection batch, recovery verifies the original eighteen IDs, creates only the other two original rows once, then activates all twenty. Duplicate CSV values are never used to infer identity.

Before mutations, a lookup must match exactly the confirmed IDs and batch membership. Partial batches must be entirely inactive. A missing batch is acceptable only with zero confirmed creations. Missing/extra records or mixed active state block mutations. For a fully created batch, all-active state succeeds without POST/PATCH; all-inactive state enters the bounded activation routine. A `202` may therefore finish as a failed verification; inspect polling. [Resume flow](architecture.md#resume-flow).

| Response / `detail.code` | Meaning |
| --- | --- |
| `404 not_found` | No retained job: unknown, expired, evicted, or restart-lost |
| `409 already_running` / `already_succeeded` | Recovery would overlap work or repeat success |
| `409 uncertain_creation` | A hospital might already exist; no safe row-to-ID reconciliation is available |
| `409 permanent_rejection` | At least one rejection is not 429, even if other rows received 429 |
| `409 unsupported_failure` | Cancelled or internally failed job |
| `409 incomplete_checkpoint` / `missing_retry_data` | Retained outcomes or original retry input are insufficient |
| `429 retry_cooldown` | Valid stored Retry-After deadline remains; response includes remaining seconds |
| `503` | Bulk capacity full, or manager is shutting down (`shutting_down`) |
| `422` | Nonempty body or malformed UUID |

Refusals use `{"detail":{"code":"...","message":"..."}}`. An uncertain creation explains: **“This batch cannot be resumed safely because one or more hospitals may already have been created.”** Upstream Retry-After delta-seconds and HTTP dates are honored; invalid/absent headers create no guessed cooldown. Refused requests preserve the previous result and attempt. Two concurrent requests cannot claim two executions. Each accepted execution permits at most two activation PATCH attempts; there is no automatic resume loop.

## Health and documentation endpoints

| Endpoint | Request | Response and behavior |
| --- | --- | --- |
| `GET /health` | No parameters/body | `200 {"status":"OK"}`; process liveness, not upstream readiness |
| `GET /` | None | `307` redirect to `/docs` |
| `GET /docs` | None | `200` Swagger HTML, supports multipart examples and Try it out |
| `GET /redoc` | None | `200` alternative generated reference HTML |
| `GET /openapi.json` | None | `200` machine-readable OpenAPI schema |
| `GET /docs/oauth2-redirect` | None | Framework documentation helper HTML; does not add application authentication |

These routes do not call the hospital directory or consume upload admission slots. Generated documentation pages load their standard UI assets in the browser. [Read-only flow](architecture.md#read-only-flows).

## Upload errors and precedence

| Status | Meaning / body |
| --- | --- |
| `400` | Malformed multipart, extra file or text field; framework `detail` string |
| `413` | Oversized file/body; `detail` string |
| `422` | Missing file, bad CSV, invalid UUID/query value; `detail` validation list (resume nonempty body uses structured code/message) |
| `503` | Endpoint admission full; `detail` string and `Retry-After: 5` |
| `500` | Unexpected synchronous processing error; sanitized plain-text `Internal Server Error`, without a fabricated batch report |

Example row validation error:

```json
{"detail":[{"loc":["body","file","row",2],"msg":"Name and address must not be empty or whitespace only.","type":"value_error.csv"}]}
```

Early admission/body safeguards can reject a request before UUID or CSV validation. Invalid uploads create no job and make no upstream mutation. Normal processing failures use the `BatchReport` contract rather than this upload-error shape. Retry-After on our admission response is a suggestion, not a capacity reservation or the upstream's quota.

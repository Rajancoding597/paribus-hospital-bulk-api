# Verification and performance

## Automated checks

```sh
python -m pytest -q
python -m pip check
```

The default suite makes no live hospital writes. **258 tests passed** after adding the runtime comments/docstrings. Runtime and smoke-tool edits were also compared through Python's syntax tree with docstrings removed: executable logic is unchanged. Test counts represent scenario checks, not a coverage percentage or a guarantee of every possible failure.

| Test area | Evidence |
| --- | --- |
| CSV boundaries, normalization and no writes on invalid input | `test_csv_upload.py`, `test_validation_api.py`, `test_bulk_api.py` |
| Ordered outcomes, shared outgoing concurrency and certainty-aware failures | `test_bulk_api.py` |
| Two-attempt activation, exact-state lookup and 500 ms delay ordering | `test_activation_retry.py` |
| Early body/file bounds, independent admission and slot recovery | `test_upload_limits.py` |
| Background ownership, cancellation, shutdown, expiry and eviction | `test_progress.py`, `test_jobs.py` |
| Original-ID preservation, 429-only replay, cooldowns, atomic claims and lifecycle | `test_resume.py`, `test_resume_lifecycle.py` |
| Owned live-test cleanup, cancellation and uncertainty accounting | `test_live_cleanup.py` (mocked by default) |

The API schema is generated from the same typed routes and models as the implementation. [API reference](api.md) describes all endpoint inputs, outputs, status meanings, and client workflows; [architecture](architecture.md) explains the concurrency and failure decisions.

## Clean-install check

On **13 December 2026 (India time)**, a fresh Python 3.12.16 virtual environment on macOS/Apple Silicon installed all **23 pinned development packages** from downloads with pip cache disabled and no inherited system-site packages. All **258 tests passed**, and `pip check` reported no broken requirements.

The README startup command worked on a spare loopback port, preserving the existing development server. Health, Swagger, ReDoc and OpenAPI returned 200; the sample curl validation normalized two rows, while the invalid sample returned 422. The saved schema matched the running API. A local upstream tripwire recorded **zero calls**; the temporary server shut down cleanly. The existing project environment and application code stayed unchanged.

The README now explicitly states its Python-on-PATH and available-port prerequisites. This records the macOS setup check; current Linux/Compose and hosted results are documented below. [Machine-readable clean-install results and source hashes](checks/clean-install.json).

## Current-code benchmark

Measured on **13 December 2026 (India time)** with the current commented runtime, on the development Apple Silicon Mac using Python 3.12.16. Three independent trials each at **one** and **five** simultaneous synchronous uploads; every CSV contained twenty hospital records. One worker, five bulk slots, twenty independent validation slots, twenty shared outgoing slots.

| Simultaneous uploads | Completed requests | Full completion time per request | Worker peak RSS range |
| --- | --- | --- | --- |
| 1 | 3 / 3 | **5.652–5.658 s** | **59.64–59.81 MiB** |
| 5 | 15 / 15 | **26.843–26.877 s** | **60.05–60.22 MiB** |

Responsiveness probes ran during each burst. Values below are **per-trial p95 ranges**, with raw counts and timings in the evidence:

| Load | `/health` | Twenty-row CSV validation | Polling a retained twenty-row report |
| --- | --- | --- | --- |
| 1 upload | 3.64–3.84 ms | 3.21–3.33 ms | 2.40–2.59 ms |
| 5 uploads | 3.47–4.35 ms | 3.30–3.49 ms | 2.46–2.89 ms |

All eighteen measured uploads returned validated, fully activated reports. Every trial observed exactly twenty concurrent upstream calls, zero probe errors, the expected creation/activation counts, and zero running jobs or occupied bulk slots afterward. Every temporary process stopped gracefully. No real hospital API calls were made.

**Method:** `scripts/benchmark.py` starts a separate localhost mock directory and a fresh application worker for each burst. Mock creation delay is 5.3 seconds and activation delay is 0.3 seconds. An unmeasured twenty-row warm-up primes the parser, models and outgoing connections. Client completion time includes upload, shared-slot waiting, creation, activation, and the complete final response. Health, validation and terminal-history polling are probed approximately every 200 ms using spare client connections.

RSS is the **application worker's lifetime high-water mark**, excluding the driver and mock server. The warmed baseline peak was 59.34–59.64 MiB; measured peak growth ranged from 0.17–0.19 MiB with one upload and 0.67–0.70 MiB with five. These small CSVs and few retained jobs do not characterize maximum-size files or a full one-hundred-job history. Probe p95 uses the nearest-rank method. Three or fifteen upload observations are too few for a reliable upload tail percentile, so the table reports the complete range.

Five maximum-size batches share one twenty-call pool: one hundred creations require roughly five 5.3-second waves, followed by administrative work. The longer per-upload wait is expected resource sharing, not evidence of an additional twenty-second CPU overhead. These results are warm development-machine bursts, **not Render latency, sustained throughput, cold-start, real rate-limit, or absolute capacity guarantees**. [Earlier measurements and tradeoffs](performance-history.md).

Reproduce the full study (roughly two minutes, with loopback sockets allowed):

```sh
python -m scripts.benchmark
```

Fast harness self-check, not a realistic latency measurement:

```sh
python -m scripts.benchmark --trials 1 --create-delay 0.1 --admin-delay 0.01 \
  --output artifacts/benchmarks/self-check.json
```

[Raw current results](benchmarks/current-code.json) contain configuration, environment, exact source hashes, every upload time, probe samples, memory, mock call counts, and cleanup checks. Logs go under ignored `artifacts/benchmarks/`. Benchmark-only metric routes exist solely in disposable subprocesses, never in the production application. The harness accepts no external upstream URL and does not alter production limits.

## Live smoke and cleanup

Use a running application whose configured upstream matches the selected directory. This is **explicitly opt-in** and creates two synthetic hospitals:

```sh
python -m scripts.live_smoke --live --app-url http://127.0.0.1:8000
```

It writes a unique ownership prefix to an ignored ledger **before** upload, verifies activation, deletes only its owned records in `finally`, and verifies their absence. A mixed-ownership batch is never deleted wholesale. Individual 204 deletion responses are accepted without JSON parsing. Default pytest checks use mocks, including tests of this cleanup tool.

A lost/uncertain response or cancellation can hide late remote writes. The tool records `cleanup_verified: false` even when current absence is established. Inspect the nonzero exit and retained ledger, let in-flight operations settle, then recheck only that run:

```sh
python -m scripts.live_smoke --live \
  --cleanup-ledger artifacts/live-smoke-REPLACE-WITH-RUN.json
```

Rechecking current absence does not erase earlier uncertainty. Test-data cleanup is separate from the application's deliberate retention of incomplete user batches. No live checks or real record writes were needed for this documentation/benchmark refresh.

## Hosted Docker acceptance

On **13 December 2026 (India time)**, the [Render Free Docker service](https://paribus-hospital-bulk-api.onrender.com/docs) passed health, docs/schema matching, one/twenty-row validation, invalid/twenty-one-row rejection, file-size and single-file checks, and unknown/malformed UUID handling. A two-row synchronous batch and a two-row background batch both completed and activated successfully. Polling returned uncached progress; resume of an already-successful batch correctly returned 409.

**All four owned hospitals were deleted.** Independent directory and batch lookups verified absence after processing settled. The background request returned 202 in 0.747 seconds and reached verified success in 6.741 seconds; these are single smoke observations, not performance guarantees. No real rate-limit or activation-failure conditions were induced. [Machine-readable hosted results](checks/hosted-acceptance.json).

GitHub Actions now also builds and starts Compose, verifies a healthy container running as UID 10001, and checks validation with an unreachable loopback upstream. Read the latest workflow result before treating a new revision as verified. This supplements the hosted Docker build and the existing mocked lifecycle tests; forced shutdown during a real upstream write and hosted sustained load remain untested.

## Assignment and rubric coverage

| Area | Review evidence / remaining verification |
| --- | --- |
| System design (25%) | Component/flow diagrams, module separation, bounded ownership, explicit in-memory and single-worker limits |
| Functionality (20%) | Required twenty-row workflow and response, validation, activation barrier; polling and safe resume bonuses |
| Performance and scalability (25%) | Reproducible current-code timings, memory and responsiveness; bounded admission/outgoing calls. Hosted smoke verified; sustained hosted capacity unverified |
| Code quality (20%) | Method docstrings, invariant comments, typed models and focused modules; no new runtime dependencies |
| Documentation and testing (10%) | API reference, failure contracts, diagrams, automated suite and inspectable raw evidence |
| Docker bonus | Dockerfile deployed on Render; Compose build/health/non-root/validation check included in CI; consult its latest result |
| Submission | [Repository](https://github.com/Rajancoding597/paribus-hospital-bulk-api), [application](https://paribus-hospital-bulk-api.onrender.com), and [docs](https://paribus-hospital-bulk-api.onrender.com/docs) published; hosted smoke cleanup verified |

No numeric score is claimed. See [deployment and handoff](deployment.md) for the final acceptance steps.

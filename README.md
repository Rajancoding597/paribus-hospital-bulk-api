# Hospital Bulk Processing API

[![Tests](https://github.com/Rajancoding597/paribus-hospital-bulk-api/actions/workflows/tests.yml/badge.svg)](https://github.com/Rajancoding597/paribus-hospital-bulk-api/actions/workflows/tests.yml)

**Live service:** [API](https://paribus-hospital-bulk-api.onrender.com) · [Interactive docs](https://paribus-hospital-bulk-api.onrender.com/docs) · [Health](https://paribus-hospital-bulk-api.onrender.com/health)

Upload **1–20 hospitals as CSV**, create them through the supplied Hospital Directory API, and activate the batch only after every creation is confirmed. Default requests return a final report; optional background processing adds polling and safe resume. Python 3.12, FastAPI and HTTPX; one worker, no database.

## Start and try it

Run from the project root with Python 3.12 available on your PATH (`python3.12 --version`). If port 8000 is occupied, choose another port in both the server and curl commands.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
```

Open [Swagger UI](http://127.0.0.1:8000/docs). Validate the included sample without creating hospital records:

```sh
curl -X POST http://127.0.0.1:8000/hospitals/bulk/validate \
  -F 'file=@samples/hospitals.csv;type=text/csv'
```

For processing, use the same file with `/hospitals/bulk`, or `/hospitals/bulk?wait=false` to receive a polling URL. Processing creates **real records** in the configured directory; ordinary uploads do not delete them afterward. The [opt-in smoke check](docs/verification.md#live-smoke-and-cleanup) creates its own synthetic records and verifies cleanup.

```csv
name,address,phone
Synthetic Hospital,"12 Example Road, Unit 1",+00-000-0000
Another Hospital,45 Example Street,
```

Required columns: `name,address`; `phone` is optional. Send one multipart file named `file`. Maximum file size: **1 MiB**. The complete file is validated before any creation request. [All input rules and error formats](docs/api.md#shared-upload-rules).

## API at a glance

| Endpoint | Result |
| --- | --- |
| `POST /hospitals/bulk` | Completed batch report; `?wait=false` returns `202` and a polling URL |
| `POST /hospitals/bulk/validate` | Normalized rows, without jobs or upstream calls |
| `GET /hospitals/bulk/{batch_id}` | Phase, attempt, counts, and the latest result |
| `POST /hospitals/bulk/{batch_id}/resume` | Background recovery of confirmed 429 rejections or activation failure |
| `GET /health` | Process health, independent of the upstream API |
| `GET /docs` | Interactive documentation; `/` redirects here |

[API reference](docs/api.md) covers parameters, response fields, statuses, errors, and curl examples for every endpoint.

## Reviewer guide

| Read | What it explains |
| --- | --- |
| [Architecture and API flows](docs/architecture.md) | Components, diagrams, concurrency, activation, resume, and decision reasons |
| [API reference](docs/api.md) | End-to-end request/response contracts and client workflow |
| [Verification and performance](docs/verification.md) | Tests, reproducible benchmark, measured results, and evidence limits |
| [Deployment and handoff](docs/deployment.md) | Docker, Render, hosted checks, and remaining submission steps |
| [Earlier measurements](docs/performance-history.md) | Historical upstream probes and why concurrency was bounded at twenty |

## Capacity and failure policy

**Five bulk jobs**, **twenty independent validations**, and **twenty shared upstream calls** per worker. Excess uploads are rejected before body reading with `503` and `Retry-After: 5`. Background jobs and resumes retain bulk capacity until processing finishes. Polling uses neither admission pool nor upstream slots.

Creations are never automatically repeated: a lost response might hide a successful write. Partial batches stay inactive. Activation allows at most two PATCH attempts per execution, with a state check before any retry. Safe resume preserves confirmed IDs and original row order; uncertain creations are refused.

Progress and resume history remain in memory for **up to 30 minutes after the latest terminal attempt**, capped at **100 finished jobs**. Restart loses history; upstream records can remain. One worker is intentional: multiple workers or replicas would need shared job storage and coordinated limits. No restart recovery, automatic rollback, deduplication, or exactly-once guarantee is claimed.

## Configuration and checks

Export variables before startup; the application does not automatically load `.env`. Compose supports its normal `.env` interpolation.

| Variable | Default |
| --- | --- |
| `HOSPITAL_API_BASE_URL` | `https://hospital-directory.onrender.com` |
| `UPSTREAM_CONCURRENCY` | `20` |
| `UPSTREAM_TIMEOUT_SECONDS` | `60` per outgoing call, excluding semaphore waiting |

```sh
python -m pytest -q
python -m scripts.benchmark
```

Tests use mocked upstream responses. The benchmark uses separate localhost processes and never accepts a real upstream URL. [Current results and method](docs/verification.md#current-code-benchmark).

**Submission status:** [public source repository](https://github.com/Rajancoding597/paribus-hospital-bulk-api) and the automated Python 3.12 test workflow are included. The service is deployed on Render Free using the Dockerfile. Hosted validation, synchronous/background processing, and verified test-data cleanup passed. GitHub Actions also checks Docker Compose; see the latest workflow result and [deployment evidence](docs/checks/hosted-acceptance.json).

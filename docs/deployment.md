# Deployment and handoff

**Current status:** the [public source repository](https://github.com/Rajancoding597/paribus-hospital-bulk-api) and automated test workflow are included. Application deployment and container runtime verification are pending. Docker Desktop is unavailable on the development Mac. Build and test the existing container on an approved Linux host or during hosted deployment. No Docker execution result is claimed.

## Docker configuration

The project supplies `Dockerfile`, `docker-compose.yml`, and `.dockerignore`. The image uses Python 3.12 slim, pinned runtime requirements, a non-root user (`appuser`, UID 10001), one Uvicorn worker, and a Python-stdlib `/health` probe. Only runtime code and requirements enter the image; the build context excludes local environments, test artifacts, and `.env` files.

On a host that supports Docker:

```sh
docker compose config
docker compose up --build -d
docker compose ps
curl --fail http://127.0.0.1:8001/health
curl --fail -X POST http://127.0.0.1:8001/hospitals/bulk/validate \
  -F 'file=@samples/hospitals.csv;type=text/csv'
docker compose logs -f api
# After verification:
docker compose down
```

Compose publishes **127.0.0.1:8001 → container 8000**, leaving the native server's port 8000 free. Override the host port with `APP_PORT=8002 docker compose up -d`. Supported upstream settings are listed in [README](../README.md#configuration-and-checks). The container has no database, persistent volume, or additional service. Restart loses in-memory progress and recovery data.

Before marking Docker verified, check: successful build with pinned dependencies, healthy/non-root execution, upload and polling against a local mock directory, safe resume, five-job/twenty-call limits, and graceful shutdown. Uvicorn gets 25 seconds to finish requests before cancellation; Compose allows 30 seconds before forced termination. Verify actual shutdown behavior on the deployment host.

## Render setup

The existing `render.yaml` describes **native Python**, not Docker. Pick one deployment mode and keep the manifest/documentation consistent:

| Mode | Configuration |
| --- | --- |
| Native Python | Existing manifest; install `requirements.txt`, start `uvicorn app.main:app --host 0.0.0.0 --port $PORT --workers 1`, health path `/health` |
| Docker | Select Docker as the service language/runtime and build `./Dockerfile`; use its CMD, health path `/health`, and `PORT=8000` to match the image; update `render.yaml` before using it as a Docker blueprint |

Render can build the image from the repository's Dockerfile without Docker running on the developer's Mac. Render's Docker build uses the Dockerfile; the supplied Compose file is a separate local/host verification entry point. [Official Render Docker instructions](https://render.com/docs/docker).

Keep **one worker and one instance** for the current in-memory registry and per-process limits. Set `HOSPITAL_API_BASE_URL`, `UPSTREAM_CONCURRENCY=20`, and `UPSTREAM_TIMEOUT_SECONDS=60`. The health endpoint deliberately does not depend on the supplied upstream service. Hosting startup delays and service limits should be evaluated on the chosen plan; see [Render service limitations](https://render.com/docs/free).

## Hosted acceptance and submission

1. Build/start the chosen deployment; verify Python version, process user where applicable, logs, `/health`, `/docs`, and `/openapi.json`.
2. Run validation with valid/invalid CSV and confirm no upstream writes. Test synchronous upload, background polling, and supported recovery using a controlled mocked upstream where failure injection is needed.
3. Run the [opt-in live smoke](verification.md#live-smoke-and-cleanup) against the hosted URL; it creates two owned records, deletes only those records, and verifies absence. Review any uncertain cleanup before proceeding. Do not rerun upstream stress tests for deployment acceptance.
4. Record deployment/container checks and final public links in the README. Recheck the documented examples and rerun the automated suite in the deployment build environment.
5. Confirm the repository's Tests workflow is green and share its link with the submission. CI is supporting evidence, not an explicit assignment deliverable.

Submit the **repository URL** and **public application URL** required by the assignment; include the direct **`/docs` URL** for reviewer convenience. No URLs are invented before deployment succeeds. A frontend, durable storage, WebSockets, and restart recovery are outside the chosen scope.

# Deployment and handoff

**Live service:** [API](https://paribus-hospital-bulk-api.onrender.com) · [Swagger](https://paribus-hospital-bulk-api.onrender.com/docs) · [Health](https://paribus-hospital-bulk-api.onrender.com/health).

On **13 December 2026 (India time)**, Render built and started the repository's Dockerfile on its **Free** plan (Oregon, one worker, port 8000). Hosted acceptance passed with four synthetic hospitals across synchronous and background uploads; every owned record was deleted and absence independently verified. [Saved hosted results](checks/hosted-acceptance.json).

The public Git repository URL is the deployment source, and auto-deploy is **Off**. After a reviewed code change and green CI, use **Manual Deploy → Deploy latest commit** in Render. This avoids publishing changes during an active in-memory job. The `render.yaml` manifest now describes the same Docker/Free configuration; it does not create a second service automatically.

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

The Tests workflow builds the image with Compose on an Ubuntu runner, checks its health, verifies UID 10001, and validates a CSV. Its upstream points at loopback port 9, so it cannot write to the real directory; cleanup stops the containers. The existing mocked suite covers processing, safe resume, limits and cancellation. On Render Free there is no shell access, so the hosted process UID was not inspected directly. Uvicorn has a 25-second graceful request deadline; Compose and the Render manifest allow 30 seconds before forced termination. Forced shutdown during a live upstream mutation was not tested.

## Render setup

`render.yaml` selects **Docker**, the **Free** plan, `main`, Oregon, `./Dockerfile`, health path `/health`, and manual deploys. Render uses the image CMD; no native Python build/start command is needed. `PORT=8000` matches the Dockerfile's Uvicorn listener. [Render Docker reference](https://render.com/docs/docker).

The service was created in Render from the public repository URL with equivalent dashboard settings. The supplied Compose file is used by local/CI verification; Render builds the Dockerfile directly.
Keep **one worker and one instance** for the current in-memory registry and per-process limits. Set `HOSPITAL_API_BASE_URL`, `UPSTREAM_CONCURRENCY=20`, and `UPSTREAM_TIMEOUT_SECONDS=60`. The health endpoint deliberately does not depend on the supplied upstream service. Hosting startup delays and service limits should be evaluated on the chosen plan; see [Render service limitations](https://render.com/docs/free).

## Repeat hosted acceptance and submission

1. Build/start the chosen deployment; verify Python version, process user where applicable, logs, `/health`, `/docs`, and `/openapi.json`.
2. Run validation with valid/invalid CSV and confirm no upstream writes. Test synchronous upload, background polling, and supported recovery using a controlled mocked upstream where failure injection is needed.
3. Run the [opt-in live smoke](verification.md#live-smoke-and-cleanup) against the hosted URL; it creates two owned records, deletes only those records, and verifies absence. Review any uncertain cleanup before proceeding. Do not rerun upstream stress tests for deployment acceptance.
4. Record deployment/container checks and final public links in the README. Recheck the documented examples and rerun the automated suite in the deployment build environment.
5. Confirm the repository's Tests workflow is green and share its link with the submission. CI is supporting evidence, not an explicit assignment deliverable.

Submit the **repository URL** and **public application URL** required by the assignment; include the direct **`/docs` URL** for reviewer convenience. The application and `/docs` links above are the verified submission URLs. A frontend, durable storage, WebSockets, and restart recovery are outside the chosen scope.

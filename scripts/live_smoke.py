"""Opt-in live checks. Never imported or run by the default test suite."""
import argparse
import asyncio
import csv
import io
import json
from pathlib import Path
from uuid import UUID, uuid4

import httpx


async def cleanup_owned(client: httpx.AsyncClient, prefix: str, batches: set[str]) -> None:
    """Delete only this run's records, then verify absence; never clear the shared directory."""
    if not prefix.startswith("PARIBUS-SMOKE-") or len(prefix) < 50:
        raise ValueError("Refusing cleanup without a run-specific ownership prefix.")
    response = await client.get("hospitals/")
    response.raise_for_status()
    records = response.json()
    if not isinstance(records, list):
        raise RuntimeError("Could not inspect records for cleanup.")
    owned = [record for record in records if str(record.get("name", "")).startswith(prefix)]
    for record in owned:
        if record.get("creation_batch_id"):
            batches.add(str(UUID(record["creation_batch_id"])))
    for batch in sorted(batches):
        path = f"hospitals/batch/{UUID(batch)}"
        response = await client.get(path)
        if response.status_code == 404:
            continue
        response.raise_for_status()
        hospitals = response.json()
        if not isinstance(hospitals, list):
            raise RuntimeError("Could not inspect batch ownership.")
        # Never delete a batch containing another run's records.
        if hospitals and all(str(h.get("name", "")).startswith(prefix) for h in hospitals):
            deletion = await client.delete(path)
            deletion.raise_for_status()
            verification = await client.get(path)
            if verification.status_code != 404:
                raise RuntimeError("Batch deletion did not verify as 404.")
    response = await client.get("hospitals/")
    response.raise_for_status()
    for record in response.json():
        if str(record.get("name", "")).startswith(prefix):
            record_id = record["id"]
            if type(record_id) is not int or record_id <= 0:
                raise RuntimeError("Owned record has an unusable hospital ID.")
            deletion = await client.delete(f"hospitals/{record_id}")
            if deletion.status_code not in {204, 404}:
                raise RuntimeError("Individual cleanup failed.")
            verification = await client.get(f"hospitals/{record_id}")
            if verification.status_code != 404:
                raise RuntimeError("Individual deletion did not verify as 404.")
    response = await client.get("hospitals/")
    response.raise_for_status()
    if any(str(h.get("name", "")).startswith(prefix) for h in response.json()):
        raise RuntimeError("Owned test records remain after cleanup.")


async def exercise(app_client: httpx.AsyncClient, directory_client: httpx.AsyncClient, ledger: Path) -> dict:
    """Create two synthetic hospitals and attempt verified owned-record cleanup even when checks fail."""
    run_id = str(uuid4())
    prefix = f"PARIBUS-SMOKE-{run_id}-"
    names = [prefix + "one", prefix + "two"]
    state = {"run_id": run_id, "prefix": prefix, "batch_ids": [], "cleanup_verified": False,
             "app_url": str(app_client.base_url), "directory_url": str(directory_client.base_url)}
    ledger.parent.mkdir(parents=True, exist_ok=True)

    def save():
        """Persist ownership and uncertainty so interrupted runs can be inspected and cleaned later."""
        ledger.write_text(json.dumps(state, indent=2))

    save()  # Ownership is durable before any hospital creation request.
    batches = set()
    error = None
    uncertain = False
    try:
        health = await app_client.get("health")
        health.raise_for_status()
        stream = io.StringIO(newline="")
        writer = csv.writer(stream)
        writer.writerow(["name", "address", "phone"])
        for name in names:
            writer.writerow([name, "Synthetic Test Road, Unit 1", ""])
        response = await app_client.post("hospitals/bulk", files={"file": ("smoke.csv", stream.getvalue().encode(), "text/csv")})
        try:
            state["report"] = response.json()
        except ValueError:
            uncertain = True
            raise RuntimeError("Upload returned an unusable response.")
        body = state["report"]
        if not isinstance(body, dict):
            uncertain = True
            raise RuntimeError("Upload did not return a report object.")
        if isinstance(body, dict) and body.get("batch_id"):
            batches.add(str(UUID(body["batch_id"])))
            state["batch_ids"] = sorted(batches)
        uncertain = type(body.get("unknown_hospitals")) is not int or body["unknown_hospitals"] != 0
        save()
        response.raise_for_status()
        if (body["total_hospitals"], body["processed_hospitals"], body["failed_hospitals"], body["unknown_hospitals"], body["batch_activated"]) != (2, 2, 0, 0, True):
            raise RuntimeError("Unexpected processing report.")
        hospitals = await directory_client.get(f"hospitals/batch/{body['batch_id']}")
        hospitals.raise_for_status()
        records = hospitals.json()
        ids = {row["hospital_id"] for row in body["hospitals"]}
        if len(records) != 2 or {h["id"] for h in records} != ids or {h["name"] for h in records} != set(names) or not all(h["active"] is True for h in records):
            raise RuntimeError("Created and activated hospitals did not match this run.")
        state["smoke_passed"] = True
    except asyncio.CancelledError:
        uncertain = True
        state["smoke_passed"] = False
        state["error"] = "Smoke run cancelled; the upload outcome may be uncertain."
        save()
        raise
    except Exception as exc:
        if isinstance(exc, httpx.RequestError):
            uncertain = True
        state["smoke_passed"] = False
        state["error"] = str(exc)
        error = exc
    finally:
        try:
            await cleanup_owned(directory_client, prefix, batches)
            state["absence_verified"] = True
            state["cleanup_verified"] = not uncertain
            if uncertain:
                state["cleanup_error"] = "Current absence verified, but a lost/uncertain creation response means late writes cannot be ruled out. Recheck this ledger after requests settle."
        except Exception as exc:
            state["cleanup_error"] = str(exc)
        state["batch_ids"] = sorted(batches)
        save()
    if error or not state["cleanup_verified"]:
        raise RuntimeError(f"Smoke or cleanup failed. Inspect {ledger} for ownership and recovery details.") from error
    return state


async def main(args):
    """Run an explicitly opted-in smoke check or recheck ownership recorded by an earlier run."""
    ledger = Path(args.cleanup_ledger) if args.cleanup_ledger else Path("artifacts") / f"live-smoke-{uuid4()}.json"
    async with httpx.AsyncClient(base_url=args.app_url.rstrip("/") + "/", timeout=420, follow_redirects=False) as app_client:
        async with httpx.AsyncClient(base_url=args.directory_url.rstrip("/") + "/", timeout=90, follow_redirects=False) as directory_client:
            if args.cleanup_ledger:
                state = json.loads(ledger.read_text())
                if state["directory_url"].rstrip("/") != args.directory_url.rstrip("/"):
                    raise RuntimeError("Directory URL does not match the cleanup ledger.")
                await cleanup_owned(directory_client, state["prefix"], set(state["batch_ids"]))
                state["absence_reverified"] = True
                ledger.write_text(json.dumps(state, indent=2))
                print(f"Current absence reverified; review any earlier uncertainty in {ledger}")
            else:
                state = await exercise(app_client, directory_client, ledger)
                print(json.dumps({"smoke_passed": state["smoke_passed"], "cleanup_verified": state["cleanup_verified"], "ledger": str(ledger)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Explicitly permit live test writes and owned-record cleanup.")
    parser.add_argument("--app-url", default="http://127.0.0.1:8000")
    parser.add_argument("--directory-url", default="https://hospital-directory.onrender.com")
    parser.add_argument("--cleanup-ledger", help="Recheck and remove this run's remaining records after any in-flight requests have settled.")
    args = parser.parse_args()
    if not args.live:
        parser.error("Live tests are opt-in; supply --live to permit test writes and cleanup.")
    asyncio.run(main(args))

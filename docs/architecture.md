# Architecture and API flows

## Components and ownership

```mermaid
flowchart TD
    Client[API client] --> HTTP[FastAPI routes]
    HTTP --> Bulk[Bulk admission: 5 jobs]
    HTTP --> Validate[Validation admission: 20 requests]
    Bulk --> CSV[Shared CSV parser]
    Validate --> CSV
    CSV --> Mode{Processing requested?}
    Mode -- Yes --> Jobs[In-memory job manager]
    Mode -- No --> Normalized[Return normalized rows]
    Jobs --> Process[Batch orchestration]
    Process --> Outgoing[Shared HTTPX client and semaphore: 20 calls]
    Outgoing --> Directory[Given Hospital Directory API]
    HTTP --> Poll[Polling bypasses upload pools]
    Poll --> Jobs
    HTTP --> Health[Health returns local liveness]
```

The parser is shared; only the bulk route hands its parsed rows to the job manager. Validation returns its rows immediately. Health does not consult the registry; polling reads a copied snapshot. The external directory owns hospital records; our registry owns progress and retry data.

| Module | Responsibility |
| --- | --- |
| `app/main.py` | HTTP parameters, status mapping, shared-client lifespan |
| `app/csv_upload.py` | Complete input validation and normalization before side effects |
| `app/upload_limits.py` | Early admission and response/job lease ownership |
| `app/upstream.py` | Pooled requests, one global outgoing semaphore, per-call deadline |
| `app/bulk.py` | Creation certainty, row merging, activation barrier, recovery preflight |
| `app/jobs.py` | Task ownership, atomic resume claim, snapshots, retention, shutdown |
| `app/models.py` | Normalized rows, public reports, strict identity/state fields |

## Validation flow

```mermaid
flowchart LR
    V[POST validate] --> Gate{Validation capacity available?}
    Gate -- No --> Full[503 before body reading]
    Gate -- Yes --> Bounds[Bound body and enforce one file]
    Bounds --> Parse[Read and validate complete CSV]
    Parse --> Response[200 normalized rows or validation error]
    Response --> Release[Release slot after response]
```

No job or upstream call is created. Validation stays available when five bulk jobs are waiting on the directory; it still shares worker CPU and memory with them.

## Bulk upload flow

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Upload route
    participant J as Job manager
    participant P as Processor
    participant U as Given directory
    C->>R: POST CSV, wait=true or false
    R->>R: Reserve bulk slot; bound and validate entire file
    R->>J: Register UUID, original rows, owned task
    J->>P: Start processing
    alt wait=false
        R-->>C: 202, batch_id, status_url, Location
    end
    loop Every row, up to 20 upstream calls shared across all jobs
        P->>U: POST with original creation_batch_id
        U-->>P: Confirmed, rejected, or uncertain outcome
        P->>J: Publish completed-row count
    end
    P->>P: Await all outcomes and check distinct IDs
    alt Every creation confirmed
        P->>U: Bounded activation routine
    else Any rejection or uncertainty
        P->>P: Keep partial records; skip activation
    end
    P-->>J: Ordered BatchReport and processing HTTP status
    alt wait=true
        J-->>R: Final report
        R-->>C: 200, 502, or 504
    end
    J->>J: Release capacity only after job AND initial response finish
```

The admission lease prevents a `202` from releasing capacity while work continues. It also prevents a completed job from freeing a slot before its initial response finishes. A task-completion callback handles cancellation even before the coroutine's first instruction. Cancellation drains child row tasks before releasing processing ownership.

## Activation flow

```mermaid
flowchart TD
    A[Every original row has a distinct confirmed ID] --> P[PATCH activation, attempt 1]
    P --> Count{200 and expected activated_count?}
    Count -- Yes --> Success[Confirmed success]
    Count -- No --> Delay[First temporary failure waits 500 ms]
    Delay --> G[GET exact IDs, count, batch membership and active flags]
    G --> State{Verified state?}
    State -- All active --> Success
    State -- Missing batch --> Fail[Confirmed activation failure]
    State -- Mixed, incomplete or unavailable --> Unknown[Activation uncertain; no further PATCH]
    State -- All inactive --> Retry{First PATCH failed temporarily?}
    Retry -- No --> Fail
    Retry -- Yes --> P2[PATCH activation, attempt 2]
    P2 --> C2{Valid success count?}
    C2 -- Yes --> Success
    C2 -- No --> G2[Final verification GET; no third PATCH]
```

Temporary means timeout, transport failure, HTTP 408, or HTTP 5xx. Other unsuccessful responses still get state verification, without the delay or another PATCH. The final GET uses the same exact-state rules: all active succeeds, all inactive/missing fails, otherwise state remains uncertain. Delays hold no upstream semaphore slot. A GET is essential because a failed response does not prove the mutation failed remotely.

## Resume flow

```mermaid
flowchart TD
    R[POST original batch UUID /resume, no body] --> Slot[Reserve shared bulk slot]
    Slot --> Local{Retained normal failure, no uncertainty, only 429 rows or activation recovery?}
    Local -- No --> Refuse[404, 409 or 429; keep previous result]
    Local -- Yes --> Claim[Atomically claim job, increment attempt, return 202]
    Claim --> Verify[verifying: GET exact known IDs and membership]
    Verify --> Safe{State safe?}
    Safe -- No --> Error[Failed snapshot with previous row report; no mutations]
    Safe -- Complete and all active --> Done[Success without new POST or PATCH]
    Safe -- All known records inactive --> Rows[POST only original 429-rejected rows once]
    Rows --> Merge[Merge by original row number; preserve confirmed IDs]
    Merge --> Barrier{All original rows now confirmed?}
    Barrier -- No --> Report[Failed report; no activation]
    Barrier -- Yes --> Activate[Existing bounded activation routine]
```

An entirely rejected batch may be absent upstream because there are no confirmed IDs to lose. An activation-only attempt has zero creation rows. Unknown creations cannot be safely matched by names/addresses because duplicate CSV rows are legitimate and the upstream has no observed idempotent creation behavior.

## Read-only flows

```mermaid
flowchart LR
    Poll[GET batch UUID] --> Prune[Expire terminal history lazily]
    Prune --> Copy[Deep-copy snapshot or return 404]
    Copy --> NoStore[200 snapshot, Cache-Control no-store]
    Health[GET health] --> OK[200 process liveness]
    Root[GET root] --> Docs[307 to docs]
    Reference[GET docs, redoc or openapi.json] --> Schema[Generated reference; no upstream calls]
```

Polling is not a job queue. Accepted jobs run in the application process; terminal history lasts up to thirty minutes after the latest attempt and one hundred finished jobs. Active jobs are never evicted. Shutdown cancels/awaits jobs before closing HTTPX. A restart loses history while remote records may remain.

## Why these choices

| Decision | Reason and boundary |
| --- | --- |
| FastAPI + stdlib CSV + HTTPX | Typed interactive API, no data-frame dependency, async pooled HTTP for a twenty-row task |
| One processor for sync, background and resume | Keeps activation and failure rules consistent across every entry point |
| Five bulk slots, separate twenty validation slots | Bounds waiting work while retaining quick validation access; excess work receives 503 instead of an unbounded queue |
| Twenty shared outgoing slots | A maximum CSV fits one creation wave; measured earlier, with no claim that it prevents rate-per-minute throttling |
| No automatic creation retry | Repeating identical requests was observed to create different IDs; uncertainty must remain explicit |
| Exact-ID state checks and two activation attempts | Allows bounded recovery without assuming an unsuccessful response means an unsuccessful mutation |
| In-memory, one worker | Allowed by the assignment; avoids a database/queue service. Replicas and restart recovery require shared durable state |
| No automatic rollback or silent deduplication | Neither is specified, and no hospital identity rule exists; report partial inactive results honestly |

No application-wide fairness scheduler is added. Individual outgoing calls wait for semaphore slots; one job can occupy all twenty first. Activation and verification share those slots. The per-call deadline begins after acquisition, so total batch time can exceed sixty seconds when calls queue or activation needs verification.

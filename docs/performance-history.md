# Earlier measurements and decision context

These are historical observations, not measurements of the final code. Use [current verification](verification.md#current-code-benchmark) for the latest implementation.

## Supplied API observations — 12 December 2026

Initial probes made eighty requests and created then deleted forty synthetic records. Creation median was **5.31 s** (range 5.28–5.75 s); three sequential creations took **16.01 s**, and twenty creations at concurrency four took **26.68 s**. Most administrative endpoints took about 0.3 s. A full twenty-record sequential run was not measured.

Later cooled-down real-API checks submitted two twenty-row uploads at each outgoing concurrency level:

| Shared outgoing calls | Full upload times |
| --- | --- |
| 20 | 11.08 s, 11.59 s |
| 30 | 6.17 s, 11.38 s |
| 40 | 6.14 s, 6.15 s |

The runs used ninety seconds of quiet between levels and verified removal of their owned records. Headers exposed no quota/reset window. An earlier shorter-pause ramp received 429 at twenty calls; a cooled-down repeat succeeded. Accumulated traffic may have contributed, but its cause and the actual rate quota remain unknown. These summarized observations informed the chosen twenty-call bound; they are not an SLA, sustained-capacity result, or proof that more concurrency is always better.

Other integration decisions came from observed behavior: repeated identical POSTs created different IDs; repeated activation of an already-active batch returned 400; absent/deleted batches returned 404; activation included `activated_count`. Current tests model these cases. Do not automatically replay uncertain creations.

## Earlier local studies

| Evidence | What it supports | Limit |
| --- | --- | --- |
| [Earlier five-upload/twenty-call study](benchmarks/final-five-twenty.json) | Bounded uploads, cancellation-era behavior, timings, RSS, health, overload and retry checks | Predates polling/resume and current comments; source hashes identify that historical version |
| [Validation capacity study](benchmarks/validation-capacity.json) | Choice of twenty independent validations; mixed bulk/validation availability | Development-Mac bursts, not a hosted or sustained-load capacity guarantee |
| [Polling localhost check](checks/polling-progress.json) | Background progress, capacity ownership, independent validation, no upstream polling | Snapshot of the implementation before safe resume |
| [Safe-resume localhost check](checks/safe-resume.json) | 18/2 recovery, original IDs preserved, concurrent refusal, cooldowns, zero polling calls | Before documentation-only edits; use current tests for present behavior |

At twenty offered 1 MiB validations, earlier median burst throughput was 189.3/s with validation p95 98.1–102.3 ms and peak worker RSS 85.4 MiB. Forty and eighty offered validations increased memory and latency for modest throughput gains. These are offered arrivals, not proof that every handler was simultaneously active. The chosen separate pool bounds retained request work while permitting validation during bulk saturation.

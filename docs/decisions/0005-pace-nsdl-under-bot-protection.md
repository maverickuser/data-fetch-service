# 0005 — Pace NSDL requests under its bot protection

Date: 2026-12-20. Status: accepted (owner asked to change how NSDL is requested so its data arrives).

## Context

On 2026-12-20 a BSE backfill made data-processing-service request NSDL data for hundreds of ISINs at once. Of 771 NSDL runs that day, the 240 or so created at 08:16–08:17 failed almost all at once with `SOURCE_CONTENT_TYPE`: NSDL answered 200 with a body that was not JSON. Runs created from 08:18 onwards, at about 50 a minute, almost all completed. The same request from a workstation returns JSON, and NSDL's responses carry an F5 bot-protection cookie. The likely cause is that its bot protection serves an HTML page to a burst of requests and lets them through again within minutes. A failed run is final (`manual_rerun`), so processing asks again only a day later.

## Decision

- An event may set `limits.pull_concurrency` (0–10; 0 keeps the default) and `limits.content_type_retry_seconds` (0–300) over the shared defaults; `defaults.content_type_retry_seconds` defaults to 0. The admitted snapshot pins them like the other limits.
- With `content_type_retry_seconds` positive, a response whose media type is wrong or missing for the job's CSV, JSON or ZIP file is a retryable `SOURCE_CONTENT_TYPE` source failure, retried no sooner than that many seconds, within `source_max_attempts` (at most 3). The failed body was not stored, so its exact media type is unknown and every wrong type is covered. Without it, the failure stays final.
- `nsdl-bond-data` downloads one file at a time (`pull_concurrency: 1`) and retries an HTML page after 45 seconds. `daily-bhavcopy` is unchanged, so a holiday's missing file (BSE serves a page) still fails at once.
- The limits apply to runs admitted after the release that carries them; runs already admitted keep their pinned snapshot. `pull_concurrency` bounds one run; the Pull queue's `maximum_concurrency = 2` bounds the service, so at most two NSDL requests are in flight at once.
- The release preflight also requires NSDL's probe to answer `application/json`, since a bot page answers 200 too; it asks once more after 45 seconds before failing.

## Consequences

- An NSDL run takes longer: six files one after another. When NSDL answers quickly a run takes seconds, or about 90 more seconds per file that is paged twice. The pull budget is 840 seconds (the 900-second Lambda less 60); the worst case, every request timing out at 120 seconds and paged between, is about 2,700 seconds. A run over budget is interrupted with `GROUP_BUDGET_EXCEEDED` and enters the automatic execution-retry chain (up to four executions, each downloading every file again), as any over-budget pull already does.
- Risk: the source client keeps no cookies, and NSDL sets an F5 bot-protection cookie. If its protection wants that cookie back, or holds a block longer than the 90 seconds of waits per file, pages persist and the data still does not arrive. The first NSDL runs after the release are checked before NSDL is called fixed; a per-source request rate or a cookie jar is the next step.
- The cause is inferred from timing; the service does not store a failed response's body. If pages persist after waits, stronger pacing (a per-source request rate) is the next step.

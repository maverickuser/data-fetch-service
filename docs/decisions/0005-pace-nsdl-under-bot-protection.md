# 0005 — Pace NSDL requests under its bot protection

Date: 2026-12-20. Status: accepted (owner asked to change how NSDL is requested so its data arrives).

## Context

On 2026-12-20 a BSE backfill made data-processing-service request NSDL data for hundreds of ISINs at once. Of 771 NSDL runs that day, the 240 or so created at 08:16–08:17 failed almost all at once with `SOURCE_CONTENT_TYPE`: NSDL answered 200 with a body that was not JSON. Runs created from 08:18 onwards, at about 50 a minute, almost all completed. The same request from a workstation returns JSON, and NSDL's responses carry an F5 bot-protection cookie. The likely cause is that its bot protection serves an HTML page to a burst of requests and lets them through again within minutes. A failed run is final (`manual_rerun`), so processing asks again only a day later.

## Decision

- An event may set `limits.pull_concurrency` (1–10) and `limits.html_retry_seconds` (0–300) over the shared defaults; `defaults.html_retry_seconds` defaults to 0. The admitted snapshot pins them like the other limits.
- With `html_retry_seconds` positive, a `text/html` response where a CSV, JSON or ZIP file was expected is a retryable `SOURCE_CONTENT_TYPE` source failure, retried no sooner than that many seconds, within `source_max_attempts`. Other wrong media types stay final.
- `nsdl-bond-data` downloads one file at a time (`pull_concurrency: 1`) and retries an HTML page after 45 seconds. `daily-bhavcopy` is unchanged, so a holiday's missing file (BSE serves a page) still fails at once.

## Consequences

- An NSDL run takes longer: six files one after another, and up to two 45-second waits per file, well inside the Pull Lambda's 900 seconds.
- With the Pull queue's two concurrent Lambdas, at most two NSDL requests are in flight.
- The cause is inferred from timing; the service does not store a failed response's body. If pages persist after waits, stronger pacing (a per-source request rate) is the next step.

# Tech debt

Known shortcuts, gaps, and stale material that no current PR fixes. Add an entry when a review or a PR leaves something knowingly unfinished; remove it in the PR that fixes it. Each entry links to where the gap is recorded; confirm it is still open before acting on it.

| Added | Item | Why it matters | Source |
|---|---|---|---|
| 2026-10-18 | The smoke suite does not verify the processor's own S3 read access to artifacts, and a BSE run that ends `skipped_unchanged` passes without a processor handoff being observed | A broken processor read grant or handoff can pass smoke | [Live verification PR](completed/live-verification-pr.md); [implementation context](data-fetch-service-implementation-context-spec.md), "Processor S3 read role" |
| 2026-10-18 | Recorded as pending: typical and maximum BSE ZIP/CSV and NSDL response sizes, and the processor latency and availability target | Memory, `/tmp`, timeout, and delivery retry settings are not tuned to measured values | [Implementation context](data-fetch-service-implementation-context-spec.md) |
| 2026-12-20 | NSDL pacing rests on a cause inferred from timing: the service stores no failed response's body, keeps no cookies, and has no per-source request rate | If NSDL's bot protection wants its cookie back or blocks for longer than 90 seconds of waits, NSDL runs keep failing; check the first runs after each release | [Decision 0005](../decisions/0005-pace-nsdl-under-bot-protection.md) |
| 2026-12-12 | The service and the release preflight ship NSDL's missing intermediate CA (`GeoTrust G5 TLS RSA4096 SHA384 2022 CA1`, valid until 2032-05-25) | It is a workaround for NSDL's incomplete chain. Remove it when NSDL serves its full chain, or replace it before 2032-05-25; until then a revocation of that CA is not honoured | [Decision 0004](../decisions/0004-ship-nsdl-intermediate-ca.md) |
| 2026-10-18 | Recorded as pending: alert owners and on-call route | Alarms have no named owner | [Implementation context](data-fetch-service-implementation-context-spec.md) |

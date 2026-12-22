# 0006 — Deliver BSE's reported trades (`icdm`) as a second event

Date: 2026-12-22. Status: accepted (G2 approved 2026-12-22; lead design in data-processing-service, [yield-price-basis HLD](https://github.com/maverickuser/data-processing-service/blob/main/docs/specs/yield-price-basis-hld.md)).

## Context

`daily-bhavcopy` downloads `DEBTBHAVCOPY{ddMMyyyy}.zip`, extracts only `fgroup{ddMMyyyy}.csv` and stores the whole archive (LLD section 5). The archive also holds `icdm{ddMMyyyy}.csv`, BSE's reported over-the-counter trades with clean weighted average prices. data-processing-service needs it to decide whether a bond's `fgroup` close includes accrued interest (its decisions 0027 and 0028); the owner approved delivering it on 2026-12-22. The manifest of one event carries one dataset URN, the bhavcopy manifest must hold exactly one file (`manifestInputs`), and the service never hands off a partial event.

## Decision

- A new event `daily-icdm` (dataset `urn:bond-platform:dataset:bse-icdm-trades`) with one job `icdm-trades`: the bhavcopy's archive URL, member `icdm{run_date:ddMMyyyy}.csv`, file `{exchangeName}_icdm{run_date:ddMMyyyy}.csv`, inputs `exchangeName` and `run_date` as the bhavcopy, scheduled at 20:05 IST on weekdays (`cron(5 20 ? * MON-FRI *)`), five minutes after the bhavcopy so the two do not request BSE at the same moment.
- `daily-bhavcopy` is unchanged: its configuration, manifest, fingerprint and baseline stay as they are, so nothing already delivered is delivered again and a missing or broken `icdm` member never stops the bhavcopy.
- Code: the configuration check pairs the event with its URN; `manifestInputs` accepts it with the BSE input rules and the `_icdm` file name; `BuildSubmission` accepts the URN with the BSE subject and inputs; the client OpenAPI becomes 1.1.0 (`daily-icdm` in the event enum); the Terraform precondition accepts the two schedules, both behind `enable_bse_schedule`; the smoke runner checks both schedules.
- Amendment (2026-12-23, owner-approved fix F-1b): BSE's icdm file ends with blank lines and a one-cell `NOTE:-"Trading price indicates price in per 100 basis"` record, whose bare quote failed strict CSV validation, so every run failed `ACQUISITION_FAILED`. The job sets `extraction.footer: bseNote`, which accepts only that trailing blank/`NOTE:-` block; the stored file stays byte-identical (the processor skips the footer) and every other CSV keeps the strict rules (LLD section 10, criterion 15).
- The processor's submission OpenAPI 1.1.0 is re-synced from data-processing-service once it has merged there; this service is released only after data-processing-service has deployed the URN, because a submission it does not know is refused with `400`, which is terminal here.

## Consequences

- LLD sections 1, 5, 6, 11 and 16 (criterion 14); AGENTS.md's BSE invariant; runbook "Backfill past days of a dataset"; the processing-service copies.
- One more archive download, run, manifest and delivery a weekday; two more objects under the 30-day lifecycle. No new IAM: the scheduler role already sends to the ingress queue.
- The owner may backfill `icdm` for past weekdays with manual runs (`POST /v1/events/daily-icdm/runs`), as the bhavcopy was backfilled on 2026-12-20; BSE serves past archives.
- Rollback: release the earlier commit; the schedule is removed and nothing else changes.

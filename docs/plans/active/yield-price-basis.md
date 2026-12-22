# Yield price basis (fetch part)

Status: design approved at G2 (2026-12-22). Decision record: [0006](../../decisions/0006-deliver-bse-reported-trades.md).

Goal: deliver the `icdm` member of the daily BSE debt archive to data-processing-service as its own event, `daily-icdm`, so that service can decide whether each bond's `fgroup` close includes accrued interest.

- Lead plan and cross-repository design (authoritative): data-processing-service's [plan](https://github.com/maverickuser/data-processing-service/blob/main/docs/plans/active/yield-price-basis.md) and [HLD](https://github.com/maverickuser/data-processing-service/blob/main/docs/specs/yield-price-basis-hld.md), with the approved requirement in that plan's folder.
- This repository's design: [LLD](../../specs/data-puller-service-lld.md) sections 1, 5, 6, 11 and 16 (behavioural criterion 14).

## Gates

Mirrored from the lead plan: G1 approved 2026-12-22; G2 approved 2026-12-22; G3 pending. Revised 2026-12-22 after design review round 1 (selection text of LLD section 5 split per event; backfill start; release condition).

## Tasks, in merge order

1. **F-0 Design documents** (`docs/yield-price-basis`): LLD, decision 0006, runbook, this plan. Merge triggers `quality.yml` only.
2. **F-1 The `daily-icdm` event**, after data-processing-service's D-1b (the URN and submission OpenAPI 1.1.0) is deployed:
   - `config/events.yaml`: the event of LLD section 5;
   - `internal/config/config.go`: the event's URN check beside the two existing ones;
   - `internal/pull/manifest.go` (`manifestInputs`): the `daily-icdm` case, one job named `{exchange}_icdm{ddMMyyyy}.csv`, BSE inputs and subject;
   - `internal/delivery/submission.go` (`BuildSubmission`): the URN with the BSE inputs and subject checks;
   - `internal/api/openapi.yaml` 1.1.0: `daily-icdm` in the event enum and the dataset example list;
   - `infra/service/schedules.tf`: the precondition accepts exactly the two schedules; `infra/service/tests` cover it;
   - `internal/smoke/runner.go`: checks both schedules;
   - `make sync-processing-docs` from data-processing-service `main` (submission OpenAPI 1.1.0 and LLD section 26);
   - AGENTS.md: the BSE invariant names both files.
   Tests: unit tests in `internal/config`, `internal/pull`, `internal/delivery`, `internal/api`, `internal/smoke`; the `make test-integration` composition test of a ZIP with three members producing the `icdm` manifest; mocked `terraform test` (LLD 16, criterion 14). Merge triggers `quality.yml` only.
3. **R-FETCH (owner)**: Actions, Release (`release.yml`: package, plan, apply) from `main`, once data-processing-service's D-1b is deployed and its reprocess selection by dataset (its LLD 25.2) is on its `main` (lead plan, cross-branch items). With `ENABLE_BSE_SCHEDULE` set as today, the new schedule is enabled. Check the next weekday's 20:05 IST run reaches `completed` and data-processing-service shows its job `COMPLETED`.
4. **R-ICDM-BACKFILL (owner)**: one `daily-icdm` run per weekday from the earliest BSE trade date data-processing-service stores (`pending`: the owner reads it there first) to the day before R-FETCH, one at a time. Required before data-processing-service's D-3 (its validation, and so its D-2b): the runs' stored `icdm` files (`runs/*/raw/icdm-trades/*/BSE_icdm*.csv`) are copied read-only by the owner within 30 days of the runs (lead plan, R-DATA part 2) and give the validation reported prices for every stored day ([runbook](../../runbook.md), "Backfill past days of a dataset").
5. **F-2 Close**: move this plan to `docs/plans/completed/` and record the release in `implementation-status.md`.

## PRs

| Task | Branch | PR | State |
|---|---|---|---|

## Progress log

- 2026-12-22: design written (decision 0006, LLD sections 1, 5, 6, 11, 16).
- 2026-12-22: design review round 2: backfill timing aligned with the lead plan.
- 2026-12-22: design review round 3: the backfill is a required predecessor of the processor's validation; its stored `icdm` files are copied within 30 days.

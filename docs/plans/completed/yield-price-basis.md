# Yield price basis (fetch part)

Status: completed (2026-12-24). Design approved at G2 (2026-12-22); R-FETCH and R-ICDM-BACKFILL have happened. Decision record: [0006](../../decisions/0006-deliver-bse-reported-trades.md).

Goal: deliver the `icdm` member of the daily BSE debt archive to data-processing-service as its own event, `daily-icdm`, so that service can decide whether each bond's `fgroup` close includes accrued interest.

- Lead plan and cross-repository design (authoritative): data-processing-service's [plan](https://github.com/maverickuser/data-processing-service/blob/main/docs/plans/active/yield-price-basis.md) and [HLD](https://github.com/maverickuser/data-processing-service/blob/main/docs/specs/yield-price-basis-hld.md), with the approved requirement in that plan's folder.
- This repository's design: [LLD](../../specs/data-puller-service-lld.md) sections 1, 5, 6, 11 and 16 (behavioural criterion 14).

## Gates

Mirrored from the lead plan: G1 approved 2026-12-22; G2 approved 2026-12-22; G3 approved 2026-12-22. Revised 2026-12-22 after design review round 1 (selection text of LLD section 5 split per event; backfill start; release condition).

## Tasks, in merge order

1. **F-0 Design documents** (`docs/yield-price-basis-fetch`): LLD, decision 0006, runbook, this plan. Merge triggers `quality.yml` only.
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
4. **R-ICDM-BACKFILL (owner)**: one `daily-icdm` run per weekday from the earliest BSE trade date data-processing-service stores (`pending`: the owner reads it there first) to the weekday before the first scheduled `daily-icdm` run's trade date after the release, one at a time and never while `bond-page-data`'s R-RUN is reprocessing. Required before data-processing-service's D-3 (its validation, and so its D-2b): the runs' stored `icdm` files (`runs/*/raw/icdm-trades/*/BSE_icdm*.csv`) are copied read-only by the owner within 30 days of the runs (lead plan, R-DATA part 2) and give the validation reported prices for every stored day ([runbook](../../runbook.md), "Backfill past days of a dataset").
5. **F-2 Close**: move this plan to `docs/plans/completed/` and record the release in `implementation-status.md`.

## PRs

| Task | Branch | PR | State |
|---|---|---|---|
| F-1 | `feat/yield-price-basis-daily-icdm` | [#34](https://github.com/maverickuser/data-fetch-service/pull/34) | merged as `29797a7` |
| F-1b | `fix/yield-price-basis-icdm-footer` | [#35](https://github.com/maverickuser/data-fetch-service/pull/35) | merged |
| F-2 | `docs/yield-price-basis-fetch-close` | this PR | closes the plan |

## Task DAG and merge triggers

**D-0 (data-processing-service #151) merges first**: the links below to its plan, HLD and `tasks.json` resolve only after it. G3 approved 2026-12-22. Task DAG source of truth: data-processing-service's [tasks.json](https://github.com/maverickuser/data-processing-service/blob/main/docs/plans/active/yield-price-basis/tasks.json) (one DAG for all three repositories) and its plan's "Task DAG" section, which holds the full graph, the waves and the cross-repository merge order. G3 approved 2026-12-22.

This repository's tasks: F-0 (design, this PR), F-1 (the `daily-icdm` event; `S-FETCH`, depends on F-0 and on data-processing-service's D-1b2 being merged and deployed, Deploy and Smoke green on its merge SHA), R-FETCH and R-ICDM-BACKFILL (owner steps), F-2 (close; `S-FETCH-CLOSE`, depends on R-FETCH and R-ICDM-BACKFILL). Estimated production lines: F-1 about 220.

```text
wave 1: D-0 (data-processing-service), F-0 (data-fetch-service), R-DATA-1 (data-processing-service), W-0 (bond-screener-web)

wave 4: D-2a3 (data-processing-service), F-1 (data-fetch-service)

wave 5: D-2b1 (data-processing-service), R-FETCH (data-fetch-service)

wave 6: R-ICDM-BACKFILL (data-fetch-service)

wave 7: F-2 (data-fetch-service), R-DATA-2 (data-processing-service)

```

### Merge triggers and procedure

| Workflow | Trigger | Effect of a merge |
|---|---|---|
| `quality.yml` | pull requests, push to `main` and `stack/**`, `workflow_call` | checks only; **a merge deploys nothing** |
| `release.yml` (package, plan, apply) | `workflow_dispatch` only | owner's R-FETCH |
| `aws-integration.yml`, `smoke.yml`, `load-resource.yml`, `destroy.yml` | `workflow_dispatch` only | none |

One PR at a time, squash, each rebased onto `main`; the fetch stack may merge as soon as a PR is approved and its dependencies have merged. F-1 starts only after data-processing-service's D-1b2 has deployed, because that service answers `400` to an unknown dataset and this service treats that as terminal. After F-1 merges, nothing changes in production until the owner runs Release (R-FETCH), which also needs the reprocess dataset filter (LLD 25.2) on data-processing-service `main`. Then R-ICDM-BACKFILL (runbook, "Backfill past days of a dataset"). F-2 follows R-FETCH and R-ICDM-BACKFILL. Rollback: Release from the earlier commit. Spurious CI failures are rerun.

## Progress log

- 2026-12-22: design written (decision 0006, LLD sections 1, 5, 6, 11, 16).
- 2026-12-22: design review round 2: backfill timing aligned with the lead plan.
- 2026-12-22: design review round 3: the backfill is a required predecessor of the processor's validation; its stored `icdm` files are copied within 30 days.
- 2026-12-22: task DAG written (`yield-price-basis/tasks.json` in data-processing-service; 25 tasks; G3 pending); merge triggers and procedure recorded.
- 2026-12-22: G3 critic round 1 addressed: D-1c, D-3b added; test and fixture splits, I-YLD-07 split between D-2a3 and D-2b1, R-RECOMPUTE before D-4, merge conditions, R-VALIDATE outcomes and stop variant, open owner choices Q-B and Q-C; task DAG now 27 tasks.
- 2026-12-22: G3 critic round 2 addressed: D-1c created blocked (skip path: merged with D-3a's PR URL); the fit-cap fallback applies in D-2a3 if its own run misses and in D-2b1 only if its own run misses; backfill end wording and design branch names aligned.
- 2026-12-22: F-1 implemented on `feat/yield-price-basis-daily-icdm` (processing copies synced from `1dd2396`).
- 2026-12-22: G3 approved by the owner with the recommended answers (every DPS and web merge deploys; D-2a2 and D-2a3 held until R-FETCH is done; R-FETCH waits for the dataset filter from D-1c or D-3a). Stale G2-pending status text corrected.
- 2026-12-23: F-1b (#35) merged: `daily-icdm` runs had failed `ACQUISITION_FAILED` on the file's bare-quote `NOTE:-` footer; another Release (apply) was needed before the backfill.
- 2026-12-24: R-FETCH done: Release runs `51138337195` (2026-12-22 18:37 UTC, commit `29797a7`, F-1) and `51297244557` (2026-12-23 09:24 UTC, commit `fa54f7a`, F-1b) each applied successfully. R-ICDM-BACKFILL has happened: the lead plan's 2026-12-23 entry records validation on the backfill runs' stored `icdm` files. The first scheduled run's outcome and the backfill's date range and run counts are not recorded. F-2 closes the plan.

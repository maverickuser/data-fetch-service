# Agent instructions — data-fetch-service

Active repository guidance. All planned increments are merged: admission/read APIs, acquisition, complete-event pull, processor delivery, reconciler and automatic retries, reruns and delivery retries, Terraform, and the release pipeline. See the status file for what has been deployed. Never edit the processing-service copies listed in `docs/specs/processing-service-copies.md` (its LLD, specification, and admission OpenAPI); change them in data-processing-service and re-sync with `make sync-processing-docs`.

## Purpose and reading order

This Go/AWS Lambda service acquires complete BSE and NSDL datasets, stores artifacts in S3, and hands a manifest location to a downstream processor. It does not implement downstream financial-data processing.

Read:

1. `docs/README.md` for the documentation map and authority labels.
2. `docs/specs/data-puller-service-lld.md` for current behaviour and architecture.
3. `docs/plans/implementation-status.md` for verified progress. `docs/plans/active/` holds the plan of any change that spans several PRs; `docs/plans/completed/` holds finished plans, including the original build plan and its per-PR descriptions; `docs/plans/tech-debt.md` lists known gaps.
4. `docs/specs/data-puller-service-spec.md` for original requirements; the LLD supersedes conflicting historical decisions.
5. `docs/specs/structured-file-processing-spec.md` when working on the processor integration boundary.

Keep current instructions and user-approved changes reflected in the LLD. Do not silently resolve contradictory contracts by inventing behaviour; identify a material ambiguity and ask a focused question when available evidence cannot resolve it.

## Repository map

- `cmd/`: thin Lambda entry points and configuration-check command.
- `internal/domain`, `internal/config`: identities, states, contracts, YAML validation, and template resolution.
- `internal/events`: CloudEvents/SQS/native EventBridge normalization into the service event model.
- `internal/admission`, `internal/pull`, `internal/acquisition`: admission, complete-event pull coordination and handoff intents, source downloads/validation/extraction.
- `internal/state`, `internal/storage`, `internal/queue`, `internal/delivery`: S3 coordination/artifacts, internal SQS publishing, and downstream handoff.
- `internal/recovery`: reconciler scans that repair durable intents and expired ownership.
- `internal/runtime`: wires Lambda entry points to the configured AWS adapters.
- `internal/architecture`: test-only package that enforces the package layering and where AWS SDKs may be imported; its `allowedImports` table is the dependency graph. A new import between module packages fails `make test-unit` until it is added there deliberately.
- `internal/api`, `internal/telemetry`: REST adapters, logs, and metrics. `internal/api/openapi.yaml` is the client contract, served at `/docs`; update it with any route or payload change (its drift test runs in `make test-unit`).
- `config/events.yaml`, `config/native-events.yaml`, `config/environments/prod.yaml`: version-controlled effective configuration and approved native EventBridge mappings.
- `infra/bootstrap`, `infra/service`: separate Terraform backend bootstrap and production runtime resources.
- `internal/awsverify`: `aws`-tagged tests run only by the AWS integration workflow against disposable resources.
- `internal/smoke`, `cmd/smoke`: real-endpoint smoke runner, tested locally against a fake deployment.
- `.github/workflows`: CI checks (`quality.yml`), manual smoke (`smoke.yml`), isolated load/resource fixtures (`load-resource.yml`), staged release (`release.yml`), data-preserving service teardown (`destroy.yml`), and disposable-resource AWS integration tests (`aws-integration.yml`, manual or required by release `plan`/`apply`).

Only claim a package or feature exists after inspecting the checkout; update this map when packages are added, renamed, or removed (`make check-docs` fails until you do).

## Local command contract

Implemented commands:

- `make fmt`: format authored code.
- `make tools`: install pinned staticcheck and errcheck (requires network).
- `make lint`: check-only gofmt, go vet, staticcheck and errcheck.
- `make test-unit`: isolated unit tests with race detection and unit-only coverage profile.
- `make coverage-check`: enforce coverage strictly greater than 95% from that profile.
- `make test-integration`: exercise the real S3 SDK with mocked HTTP, BSE/NSDL event-to-state and source-to-artifact composition, the `daily-icdm` archive-to-manifest composition, HTTP admission/read routes, and processor delivery with an in-memory HTTP handler. Integration coverage is separate from the unit gate.
- `make test-load`: run isolated 64-MiB streaming, 32-MiB ZIP, and slow-response acquisition fixtures with timing/allocation logs; the manual workflow also captures peak process memory.
- `make build`: build implemented production entry points/packages, including the API, Admission, Pull, Delivery, and Reconciler Lambdas.
- `make configcheck`: validate the effective event configuration and print its revision.
- `make check-docs`: check documentation against the checkout: relative links, paths and packages named in this file, `make` targets named in current documents, and the decision-record index. Its own tests run first.
- `make sync-processing-docs`: copy the processing service's LLD, specification, and admission OpenAPI from `origin/main` of `PROCESSING_DIR` (default `../data-processing-service`) and record the source commit.
- `make check-workflows`: validate the release dependency chain, reusable AWS integration trigger, the teardown's guards and kept-resource set, and workflow shell syntax.
- `make check-contract`: verify supplied OpenAPI JSON/YAML equivalence (Ruby standard library).
- `make check-infra`: Terraform `fmt -check`, `validate`, and mocked `terraform test` for `infra/bootstrap` and `infra/service`; pass `TERRAFORM=` when the pinned 1.16.4 binary is not on `PATH`. Needs network for the provider, no AWS credentials.
- `make package`: build one reproducible `bootstrap`+config ZIP per Lambda under `dist/` and write `dist/release.json` with the configuration revision and base64 SHA-256 of each ZIP.
- `make check`: run all implemented deterministic gates.

When adding or changing a `make` target, update this list in the same PR. A documented command must perform its advertised checks; never use success-returning placeholders. Local deterministic checks require no AWS credentials. Real AWS integration and production smoke tests run through the documented GitHub workflows using configured inputs.

## Implementation invariants

- Prioritize readable code: cohesive functions, descriptive names, and straightforward control flow. Add a brief comment immediately above each authored production function/method, starting with its name and explaining its purpose/result. Include caller-relevant side effects or failure/concurrency guarantees when needed. Keep comments current; avoid paraphrasing the code or adding boilerplate. Generated code is excluded; test names/scenario comments and obvious inline callbacks need not repeat themselves. Size/complexity metrics prompt review, not mechanical splitting.
- Normalize CloudEvents/native AWS triggers before domain logic. Use business event identity rather than SQS message IDs for request deduplication.
- Resolve dates once from logical scheduled time in Asia/Kolkata; preserve snapshot dates and inputs through retries.
- Each BSE event selects exactly its one configured CSV from the same archive: `daily-bhavcopy` the fgroup member as `{exchangeName}_fgroup{ddMMyyyy}.csv`, `daily-icdm` the icdm member as `{exchangeName}_icdm{ddMMyyyy}.csv` (decision 0006); the exchange comes from event inputs. NSDL produces six separate ISIN-prefixed JSON files.
- Never hand off a partial event. Only validated completed S3 objects belong in the manifest.
- Preserve complete-event deduplication against the latest HTTP-202-accepted baseline. Only 202 means accepted; no callback/polling for processor business completion.
- Keep source attempts, delivery attempts, automatic execution retries, and AWS SDK retries distinct. Pull crash/timeout allows three retries after the initial execution, four executions total; BSE 404 and other business failures do not enter that retry chain.
- Preserve conditional ownership/generation fencing, immutable history, durable transition/dispatch intents, and recoverability across every write boundary. Never overwrite coordination blindly or allow overlapping authoritative owners.
- Keep bounded streaming validation, temporary-storage limits, cancellation, and cleanup. Do not replace these with unbounded buffering.
- Retain the accepted fingerprint beyond artifact expiry. No success or live-readiness claims without evidence.

## Test and review expectations

Read `docs/engineering/go-standards.md` and `docs/engineering/pr-review.md`. Apply the explicitly adopted language rules, provide evidence for review findings, and distinguish required fixes from nonblocking preferences. The agreed workflow uses separate implementer-agent and reviewer-agent passes; no human approval is required for local PR review. Do not claim a GitHub approval by a human or fabricate review identity.

Add meaningful unit and mocked integration tests with every behavioural change. Unit statement coverage must be strictly greater than 95% over all authored production packages, including adapters and packages without tests. Do not round up, exclude difficult code, or mix integration coverage into this result. Preserve only explicit generated/vendor/test exclusions.

Test externally observable outcomes and interruption/retry paths. Use injected clocks, IDs, and boundary fakes for deterministic recovery tests. Use actual handlers and business logic in API integration tests. Real-endpoint smoke tests must use the actual configured sources and processor; mocks or missing configuration cannot produce a successful smoke result.

Inspect the current branch, worktree, applicable nested guidance, and implementation status before editing. Preserve unrelated changes. Run checks appropriate to the PR and report what ran, what passed, and what could not run.

## PR and release workflow

Branch from `main` and target `main`. Keep each diff focused, and include test evidence and any migration/operational effect in the PR description. If a change is split into dependent PRs, each child targets its parent branch until that parent merges; merge bottom-up, rerun required checks on rewritten heads, and do not replay squashed parent commits. Keep implementation-status entries accurate and link actual PRs; do not invent links or mark planned work complete.

Implement, agent-review, and run deterministic tests locally; PRs never apply Terraform or need live AWS resources. Deployment happens only through the manual GitHub workflows, normally run from `main`; a rollback runs `Release` from the earlier commit (see the [runbook](docs/runbook.md)). They assume the dedicated AWS role through OIDC using the `AWS_ROLE_TO_ASSUME` secret. Role ARN, processor integration, and fixtures are deployment inputs. Queue ARN/URL come from this service's Terraform outputs. Keep secrets out of source and logs, and keep destructive test fixtures separate from production data.

## Context management

The repository, not the conversation, holds durable state. When to compact or clear, and what a summary must keep, is in `docs/engineering/context-management.md`. After any compact or purge, re-read this file and the status file, and check the branch and `git status` before editing.

## Keeping guidance current

Update canonical specs, examples, commands, and status when behaviour changes. Store substantial new decisions in `docs/decisions/`, list them in its README, and link them from the LLD. Add a known gap you leave unfixed to `docs/plans/tech-debt.md`, and remove it in the PR that fixes it. Keep this file concise by linking detailed designs rather than copying them. Add scoped guidance only for real directory-specific requirements. `CLAUDE.md` only imports this file, so Claude Code and other agents read the same instructions.

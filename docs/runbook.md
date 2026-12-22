# Runbook

How to release and operate the deployed service. As of the last update to the [implementation status](plans/implementation-status.md), only the `package` stage has run and no service has been applied; steps below that depend on a deployment are written from the design and have not been exercised.

## Releasing

Everything runs from the manual `Release` workflow (Actions → Release → Run workflow) on `main`. It never starts on push or pull request. Pick a stage:

| Stage | What it does | What it creates in AWS |
|---|---|---|
| `package` | Runs all CI gates, builds the five Lambda ZIPs, uploads them | State bucket `data-fetch-service-terraform-state`, package bucket `data-fetch-service-packages`, five objects under `releases/{commit}/{config revision}/` |
| `plan` | The above, then plans the service stack and publishes the plan | Nothing more |
| `apply` | The above, then applies that exact plan. It runs no smoke suite | The whole service |

At `apply`, the `Plan service` job publishes a summary of resource changes in the run summary and the full plan as the `service-plan` artifact. The `Apply saved plan` job then applies that saved plan without a manual approval pause; Terraform rejects it if the state changed after planning. To review changes before they reach AWS, run stage `plan` first and read its `service-plan` artifact. The apply job publishes the deployed commit, configuration revision, and Terraform outputs in the run summary and as the `deployment-outputs` artifact.

A package is never overwritten: re-running a commit re-uses its objects, and a differing ZIP under the same key fails the run.

Before any stage mutates AWS, a read-only preflight checks the deployment role and ownership/availability of the fixed state and package bucket names. For `plan` and `apply`, it also requires the hosted-zone input, checks the hosted-zone name, and confirms that the processor endpoint and the BSE and NSDL source hosts are reachable. For `apply`, it also requires `PROCESSOR_READER_ROLE_ARNS` to list at least one existing IAM role in this account and NSDL to return HTTP 200 for `SMOKE_NSDL_ISIN`. Both stages must pass the disposable-resource AWS integration workflow before the service stack is planned. A failed preflight prevents package-bucket changes. If AWS integration fails, the package stage may already have run, but the service stack is not planned or applied.

Required repository configuration:

- Secret `AWS_ROLE_TO_ASSUME`. To sign POST requests with this role, for example from the manual `Smoke` workflow, it needs `execute-api:Invoke` on the service's `api_post_invoke_arn` output.
- Secret `HOSTED_ZONE_ID` (needed from `plan` onward); secrets `SMOKE_NSDL_ISIN` and `PROCESSOR_READER_ROLE_ARNS` (a JSON list of the processor's role ARNs, from its `source_reader_role_arns` output, needed for `apply`). GitHub masks secret values, so logs and the Terraform plan show them as `***`.
- Environment `prod`; every release job runs in it.
- Optional variables: `AWS_REGION` (default `ap-south-1`), `ENABLE_INGRESS_CONSUMPTION` and `ENABLE_BSE_SCHEDULE` (default `false`), `EXTERNAL_PRODUCER_ROLE_ARNS` (JSON list, default `[]`), `SMOKE_BSE_FALLBACK_WEEKDAYS`.

First rollout order: the processing service must be deployed first, because delivery submits to its `POST /v1/event-ingestions` route in the same account. `config/environments/prod.yaml` sets `processor.enabled: true`, so delivery submits to the processor as soon as runs complete. Release with both activation switches `false`, then set `ENABLE_INGRESS_CONSUMPTION` and `ENABLE_BSE_SCHEDULE` to `true` and release again.

The release no longer runs the smoke suite (2026-10-11); the suite is being redesigned. Until then, verify a deployment with a manual BSE and NSDL run through the API. The manual `Smoke` workflow still exists but expects an enabled BSE schedule and ingress consumption, so it fails against the initial rollout.

## Verifying AWS behaviour

The manual `AWS integration` workflow creates a disposable bucket and queue, runs the `aws`-tagged tests in `internal/awsverify` (conditional writes, immutable-record collisions, missing-key 404s, SQS redelivery), and deletes the resources even when tests fail. A warning in its last step means a resource was left behind and should be deleted by hand.
`Release` calls the same workflow for `plan` and `apply`. The deployment role needs permission to create and delete the disposable `data-fetch-service-verify-*` bucket and queue, in addition to its release permissions.

The manual `Load and resource` workflow uses isolated in-memory source responses and temporary files. It measures a 64-MiB streamed CSV, a 32-MiB ZIP member, and a source that stalls until its request deadline. Its artifact contains test timing/allocation logs and `/usr/bin/time` peak process memory. Run it before raising source-size or concurrency limits; it does not call AWS or public source endpoints and does not prove deployed Lambda capacity.

## Rolling back

Code and configuration roll back together. Run `Release` at stage `apply` from the earlier commit (Run workflow → pick the tag or branch at that commit). Its packages are still in the package bucket, so the Lambdas return to exactly that build and configuration revision. Run stage `plan` from that commit first and check its `service-plan` artifact for anything other than Lambda code and environment changes.

## Tearing down

The manual `Destroy service` workflow (Actions → Destroy service → Run workflow, on `main`) removes the `infra/service` runtime: Lambdas, API and `fetch.kagent.app` records, certificate, queues and DLQs, schedules, IAM, alarms, and log groups. It never touches `infra/bootstrap` or the Terraform state bucket.

It keeps the artifact and state buckets with their versioning, encryption, lifecycle, and bucket policies. They stay in Terraform state, so the accepted fingerprints survive and the next `Release` `apply` reuses the buckets without an import.

| Stage | What it does |
|---|---|
| `plan` | Plans a targeted destroy of every runtime resource in state and publishes it as the `destroy-plan` artifact. Changes nothing |
| `destroy` | The above, then applies that exact plan. Needs `confirm` set to `data-fetch-service` |

The plan fails if it would delete a kept bucket resource. After apply, the workflow fails if anything other than the kept resources is left in state. It shares the `release-prod` concurrency group, so it never overlaps a release. It needs the secrets `AWS_ROLE_TO_ASSUME` and `HOSTED_ZONE_ID`. Messages still in the queues are lost, so set `ENABLE_INGRESS_CONSUMPTION` and `ENABLE_BSE_SCHEDULE` to `false` and release first if in-flight work matters. Deleting the kept buckets is a separate, manual operation.

## Operating

- **Failed run:** `GET /v1/runs/{run_id}` for the phase, `/history` for the failure stage and code, `/pulls` for per-job results.
- **File not published (`SOURCE_NOT_FOUND`), for example an exchange holiday:** no automatic recovery. Submit a manual run for the date you want with `POST /v1/events/daily-bhavcopy/runs`.
- **Backfill past days of a dataset** (for example `daily-icdm` from the earliest BSE trade date data-processing-service stores, decision 0006, once released): one `POST /v1/events/{event_type}/runs` per weekday with `{"inputs": {"exchangeName": "BSE", "run_date": "YYYY-MM-DD"}}`, signed (SigV4, `execute-api`) and with an `Idempotency-Key` naming the event and date, one at a time: wait for each run's `latest_phase` to be terminal before the next. A holiday's run fails with `SOURCE_NOT_FOUND`, which is expected. The processor orders each date's jobs itself.
- **Pull failed for another reason:** `POST /v1/runs/{run_id}/reruns` repeats the whole event from its original snapshot and date.
- **Delivery failed but files are stored:** `POST /v1/runs/{run_id}/delivery-retries` resubmits without downloading again. It returns `410` once the artifacts have expired (30 days); use a full rerun then.
- **Automatic retries:** a crashed or timed-out pull is retried up to three times as linked child runs. Follow `latest_run_id` in the run detail.
- **Dead-letter queues:** `data-fetch-service-{ingress,pull,delivery}-dlq`. A message there has failed five receives. Read its body for the run ID, check that run's state, and redrive to the source queue only after the cause is fixed; the handlers treat an already-finished run as stale and acknowledge it.
- **NSDL TLS failures (`SOURCE_TRANSPORT` on NSDL jobs, or the release preflight's NSDL check failing with curl exit 60):** NSDL sends only its leaf certificate, so the service and the preflight trust a shipped copy of its intermediate, `internal/acquisition/certs/geotrust-g5-tls-rsa4096-sha384-2022-ca1.pem` (DER SHA-256 `0030c68c53fc05237fcc7ab6017d81febba06315526c57f7e72907c87b982b61`, valid until 2032-05-25). Inspect the served chain with `openssl s_client -connect www.indiabondinfo.nsdl.com:443 -servername www.indiabondinfo.nsdl.com -showcerts`. If NSDL now uses a different issuing CA, replace the file and its test pins. If NSDL serves the full chain, remove the file. [Decision 0004](decisions/0004-ship-nsdl-intermediate-ca.md) has the steps for both.
- **Alarms:** queue oldest-message age, DLQ depth, handler retry outcomes, and Lambda errors. None has a notification target yet, so they must be watched in CloudWatch.

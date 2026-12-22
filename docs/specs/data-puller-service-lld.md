# Data Puller Service — Low-Level Design

Status: design decisions agreed; implementation and deployment validation outstanding. Updated: 2026-09-26; 2026-12-22 (event `daily-icdm`, [decision 0006](../decisions/0006-deliver-bse-reported-trades.md), accepted at G2 on 2026-12-22: sections 1, 5, 6, 11 and 16).

## 1. Scope and agreed decisions

This design implements [data-puller-service-spec.md](data-puller-service-spec.md) with the subsequent decisions below. Where the earlier specification differs, this document defines the intended implementation. The separate [structured-file-processing-spec.md](structured-file-processing-spec.md) describes processing semantics; its HTTP admission endpoint and manifest ingestion are integration work for that service.

| Area | Decision |
|---|---|
| Repository and language | GitHub: https://github.com/maverickuser/data-fetch-service; Go; AWS SDK for Go v2 |
| Runtime | Standard AWS Lambda, not Lambda Managed Instances |
| Network placement | All five Lambdas run outside any VPC; see [Network placement](#network-placement). The structured-file processor runs its Lambdas in the shared VPC and is reached through its IAM-protected API Gateway route |
| Optimisation objective | Minimise measured cost per completed event; no strict batch latency target. Preserve correctness, bounded recovery, and backlog completion within retention |
| Infrastructure and deployment | Terraform, deployed through GitHub Actions |
| Deployment environment | `prod` only; GitHub Actions uses the `prod` environment and `config/environments/prod.yaml` |
| Resource naming | Prefix `data-fetch-service`; use descriptive resource suffixes only, without region, account ID, or environment suffixes |
| Ingress queue ownership | Dedicated to and owned by data-fetch-service; service Terraform creates the queue, DLQ, policies, and Admission Lambda event source mapping; exports queue URL and ARN for producers |
| Configuration | Version-controlled YAML; Terraform creates schedules from it |
| Triggers | EventBridge Scheduler and CloudWatch Events/EventBridge rules → ingress SQS, external SQS messages, manual REST API; normalize to CloudEvents 1.0 |
| Sources | Public unauthenticated HTTPS GET; no hostname allowlist |
| Formats | CSV, JSON, or ZIP containing exactly one selected CSV/JSON member |
| S3 filenames | Preserve source filenames by default; BSE extracted CSV uses `{exchangeName}_fgroup{run_date:ddMMyyyy}.csv`, and since decision 0006 the reported-trades CSV `{exchangeName}_icdm{run_date:ddMMyyyy}.csv`; ISIN-based JSON API outputs use `{isin_code}_{job_id}.json` from event inputs |
| Event completion | All required downloads must succeed before downstream handoff |
| Downstream interface | One asynchronous HTTP request containing a complete event manifest location |
| Service success | Processor returns HTTP 202; no processing completion callback |
| Deduplication | Compare complete event dataset with last handoff accepted with 202 |
| Changed data | If any file changes, hand off all files; if none change, skip |
| Manual force | `force: true` bypasses content deduplication, not active-run protection |
| Failure policy | Up to three source attempts per job per run; three delivery attempts; Pull Lambda crash/timeout gets three automatic full-event retries after the initial execution |
| Active duplicates | Return the existing active run ID for the same event and inputs |
| State storage | S3; append-only history, with mutable coordination objects as an exception |
| Observability | REST APIs for event snapshots, status, attempts, active runs, and date-based history |
| Retention | Files, manifests, run history, and snapshots: 30 days |
| Long-lived metadata | Latest accepted fingerprint and compact coordination state survive file expiry |
| API authentication | None initially; source configuration remains repository-managed |
| Test gates | Unit statement coverage strictly greater than 95%; mocked API integration tests; real-dependency smoke tests, all executed through GitHub Actions |

Important changes from the earlier specification: replace per-file `raw-file-ready` handoff with a complete event manifest; replace “last successfully processed” with “last HTTP-accepted handoff”; group download success is an intermediate state, not final service completion.

## 2. Component block diagram

```mermaid
flowchart LR
    Repo[GitHub: Go code and YAML] --> CI[GitHub Actions]
    CI --> TF[Terraform]
    TF --> Schedule[EventBridge Scheduler]
    Schedule --> IngressQ[Service-owned ingress SQS]
    Rules[CloudWatch Events / EventBridge rules] --> IngressQ
    Producer[External producer] --> IngressQ
    User[API caller] --> Gateway[API Gateway HTTP API]
    Gateway --> API[API Lambda]
    IngressQ --> Admission[Admission Lambda]
    Admission --> State[(S3 state and history)]
    API --> State
    Admission --> WorkQ[Pull SQS]
    API --> WorkQ
    WorkQ --> Pull[Pull Lambda]
    Pull --> Sources[Public HTTPS sources]
    Pull --> Artifacts[(S3 files and manifests)]
    Pull --> State
    Pull --> DeliveryQ[Delivery SQS]
    DeliveryQ --> Delivery[Delivery Lambda]
    Delivery --> Processor[Structured-file processor HTTP API]
    Processor -->|Read manifest and files| Artifacts
    Delivery --> State
    Timer[Recovery schedule] --> Recovery[Reconciler Lambda]
    Recovery --> State
    Recovery --> WorkQ
    Recovery --> DeliveryQ
```

Each SQS queue has a dead-letter queue. All Lambdas emit structured logs and metrics to CloudWatch. These connections are omitted from the diagram for readability.

### Network placement

The five fetch Lambdas run outside any VPC (decided 2026-10-06, to avoid an always-on NAT gateway). They need only the public BSE/NSDL sources, the processor's public API Gateway hostname, S3, SQS, and CloudWatch Logs, and no private resource. A Lambda outside a VPC has no listening port either: it runs only when AWS invokes it after an IAM check, so moving it out of a VPC opens no inbound path. Inside the VPC its security group allowed HTTPS to any address through NAT, so outbound access is unchanged too.

```mermaid
flowchart LR
    subgraph Fetch[Fetch Lambdas, no VPC]
        APIv[API Lambda]
        Adv[Admission Lambda]
        Pullv[Pull Lambda]
        Delv[Delivery Lambda]
        Recv[Reconciler Lambda]
    end
    S3[(S3 artifact and state buckets)]
    SQS[(AWS-managed SQS)]
    ProcAPI[Processor API Gateway: processing.kagent.app]
    Sources[Public BSE/NSDL HTTPS]
    Pullv --> Sources
    Pullv --> S3
    APIv --> S3
    Adv --> SQS
    Delv -->|SigV4| ProcAPI
    Recv -->|SigV4| ProcAPI
```

S3 and SQS calls use the regional public AWS endpoints over TLS and are authorized by IAM, bucket, and queue policies. None of those policies depends on a VPC endpoint. What the VPC placement gave up: VPC flow logs for these functions and the option of a domain allow-list firewall on egress. CloudTrail data events and the service's own structured logs remain.

### Contract with structured-file processing

The processor owns its own placement: its Lambdas run in the shared VPC from `cloud-platform-network` to reach its database, and this service does not read the network state. The processor runs in the same AWS account and exposes `https://processing.kagent.app/v1/event-ingestions`. Its `POST /v1/event-ingestions` route is IAM-protected; the fetch Delivery and Reconciler roles grant `execute-api:Invoke` on that route in this account and region with the API ID and stage wildcarded, so this service reads no processor Terraform state ([decision](../decisions/0001-processor-route-wildcard.md)).

Terraform preconditions and the release preflight check the processor endpoint and route ARN. Apply processor infrastructure first and this service second. The final smoke test sends a SigV4-signed request through the processor API Gateway hostname and verifies its HTTP 202 receipt.

### Component responsibilities

| Component | Responsibility |
|---|---|
| API Lambda | Admit manual runs, request reruns, expose read APIs |
| Admission Lambda | Validate SQS triggers and invoke the same admission logic as the API |
| Pull Lambda | Execute one complete event group with bounded concurrent jobs; prepare manifest |
| Delivery Lambda | Send the manifest location to the processor; persist acceptance or failure |
| Reconciler Lambda | Repair interrupted state commits and enqueue operations; terminate abandoned executions |
| S3 artifact bucket | Run-specific immutable downloads, extracted files, manifests |
| S3 state bucket | Snapshots, history, attempts, listings, coordination, acceptance evidence |

One group runs in one Pull Lambda invocation initially. Goroutines execute independent jobs, while one coordinator owns run-level transitions. This avoids cross-Lambda fan-in coordination. The entire download group must fit its configured Lambda budget; exceeding that budget triggers the bounded automatic full-event retry policy; after that budget is exhausted, manual recovery is required. Larger groups would require a later architecture change.

## 3. Identity and terminology

- `event_type`: YAML definition ID, such as `nsdl-bond-data`.
- `event_id`: producer-assigned identity of one triggering event; reused on transport retries.
- `run_id`: service-generated execution ID. One event may have several linked runs through automatic execution retries or manual reruns.
- `pull_job_id`: configured endpoint ID within the event.
- `execution_key`: SHA-256 of canonical JSON containing `event_type` and normalized, resolved inputs. It identifies overlapping work, independent of `event_id` and `force`.
- `request_key`: hash of producer namespace and `event_id`, or the manual API idempotency key. It prevents transport redelivery from creating fresh runs after a run finishes.
- `config_revision`: SHA-256 of the effective configuration plus deployment Git commit.
- `parent_run_id`: prior run for an automatic execution retry, manual rerun, or delivery retry.
- `retry_root_run_id` and `execution_retry_index`: identify an automatic execution chain and its retry index (0 for initial execution, 1–3 for automatic retries).

Normalize inputs against the YAML schema. Sort JSON object keys deterministically; preserve array order and string case unless the schema explicitly normalizes a value. Resolve date variables once from the trigger's logical time and timezone. A rerun preserves those resolved values instead of recalculating today's date.

Different configuration revisions do not bypass an active run with the same execution key. After that run ends, configuration differences participate in content deduplication.

## 4. Repository and Go packages

```text
cmd/
  api/                  # Lambda entry points
  admission/
  pull/
  delivery/
  reconciler/
  configcheck/          # YAML validation and effective-config compilation
internal/
  domain/               # Event, Run, PullResult, Manifest, Transition
  config/               # Typed configuration, validation, template resolution
  admission/            # Input normalization, idempotency, active-run claims
  orchestration/        # Group execution and completion gate
  acquisition/          # HTTP fetch, bounded validation, ZIP selection, hashing
  state/                # Immutable records, conditional coordination, recovery
  storage/              # S3 streaming and multipart handling
  delivery/             # HTTP handoff and attempt budget
  api/                  # REST routes and response projections
  telemetry/            # Structured logs and metrics
config/events.yaml
config/environments/prod.yaml
infra/bootstrap/        # Terraform state bucket; deployment role supplied by user
infra/service/          # Runtime resources
docs/
.github/workflows/
```

Keep business logic independent of Lambda adapters. Use interfaces for S3 state, artifact storage, queues, HTTP clients, clock, and ID generation so failures can be tested deterministically.

```mermaid
classDiagram
    class AdmissionService {
      +Admit(trigger) RunReference
      +Rerun(runID, force) RunReference
    }
    class RunCoordinator {
      +Execute(runID)
      +BuildManifest(results) Manifest
    }
    class PullExecutor {
      +Pull(job, snapshot) PullResult
    }
    class DeliveryService {
      +Deliver(runID)
    }
    class StateStore {
      <<interface>>
      +ClaimExecution(key, runID)
      +CommitTransition(transition)
      +ReadRun(runID) RunView
      +ReadAcceptedBaseline(key)
    }
    class ArtifactStore {
      <<interface>>
      +PutStream(key, reader) Artifact
      +PutManifest(manifest) Location
    }
    class QueuePublisher {
      <<interface>>
      +Publish(queue, runID)
    }
    AdmissionService --> StateStore
    AdmissionService --> QueuePublisher
    RunCoordinator --> PullExecutor
    RunCoordinator --> StateStore
    RunCoordinator --> ArtifactStore
    RunCoordinator --> QueuePublisher
    PullExecutor --> ArtifactStore
    DeliveryService --> StateStore
```

## 5. YAML configuration

Example schema, with proposed operational defaults. Resource sizing and limits below are initial values to verify under load, not measured capacity guarantees.

```yaml
schema_version: 1
defaults:
  pull_concurrency: 3
  request_timeout_seconds: 120
  source_max_attempts: 3
  pull_execution_max_retries: 3        # three retries after initial execution; four runs total
  max_download_bytes: 1073741824       # 1 GiB per response
  max_extracted_bytes: 4294967296      # 4 GiB selected ZIP member
  max_zip_entries: 10000
  max_compression_ratio: 100
  max_validation_token_bytes: 1048576  # bound individual field/string buffering
  source_user_agent: 'Mozilla/5.0 (Windows NT 10.0; ...) Chrome/130.0.0.0 Safari/537.36'  # see decision 0003
  content_type_retry_seconds: 0                # >0: a wrong or missing media type is retried after this wait (decision 0005)
processor:
  enabled: false
  url: "https://processor.example.invalid/v1/event-ingestions"
  request_timeout_seconds: 30
  max_attempts: 3
events:
  - id: daily-bhavcopy
    enabled: true
    dataset_type: urn:bond-platform:dataset:bse-debt-trades
    timezone: Asia/Kolkata
    inputs:
      exchangeName:
        type: string
        required: true
        pattern: "^[A-Za-z0-9-]+$"
      run_date:
        type: date
        default: trigger_date
    schedule:
      enabled: true
      expression: "cron(0 20 ? * MON-FRI *)" # agreed: 20:00 IST, Monday through Friday
      timezone: Asia/Kolkata
      inputs:
        exchangeName: BSE
    jobs:
      - id: debt-bhavcopy
        request:
          method: GET
          url_template: "https://www.bseindia.com/download/BhavCopy/Debt/{file_name}"
          variables:
            file_name:
              template: "DEBTBHAVCOPY{run_date:ddMMyyyy}.zip"
        response:
          format: zip
          extraction:
            member_path: "fgroup{run_date:ddMMyyyy}.csv"
            format: csv
            filename_template: "{exchangeName}_fgroup{run_date:ddMMyyyy}.csv"
  - id: daily-icdm                       # decision 0006: BSE's reported trades, same archive
    enabled: true
    dataset_type: urn:bond-platform:dataset:bse-icdm-trades
    timezone: Asia/Kolkata
    inputs:
      exchangeName:
        type: string
        required: true
        pattern: "^[A-Za-z0-9-]+$"
      run_date:
        type: date
        default: trigger_date
    schedule:
      enabled: true
      expression: "cron(5 20 ? * MON-FRI *)" # five minutes after daily-bhavcopy
      timezone: Asia/Kolkata
      inputs:
        exchangeName: BSE
    jobs:
      - id: icdm-trades
        request:
          method: GET
          url_template: "https://www.bseindia.com/download/BhavCopy/Debt/{file_name}"
          variables:
            file_name:
              template: "DEBTBHAVCOPY{run_date:ddMMyyyy}.zip"
        response:
          format: zip
          extraction:
            member_path: "icdm{run_date:ddMMyyyy}.csv"
            format: csv
            filename_template: "{exchangeName}_icdm{run_date:ddMMyyyy}.csv"
            footer: bseNote
  - id: nsdl-bond-data
    enabled: true
    dataset_type: urn:bond-platform:dataset:nsdl-security
    schedule:
      enabled: false
    inputs:
      isin_code:
        type: string
        required: true
        pattern: "^[A-Z0-9]{12}$"
    jobs:
      - id: isin-details
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/isins?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_isin-details.json"
      - id: instrument-details
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/bdsinfo/instruments?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_instrument-details.json"
      - id: coupon-details
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/bdsinfo/coupondetail?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_coupon-details.json"
      - id: redemptions
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/bdsinfo/redemptions?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_redemptions.json"
      - id: listings
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/bdsinfo/listings?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_listings.json"
      - id: credit-ratings
        request:
          method: GET
          url_template: "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/bdsinfo/credit-ratings?isin={isin_code}"
        response:
          format: json
          filename_template: "{isin_code}_credit-ratings.json"
```

Agreed initial event scope and trigger assignment:

| Event | Normal trigger | Input and execution |
|---|---|---|
| `daily-bhavcopy` | EventBridge Scheduler → ingress SQS at 20:00 IST, Monday through Friday | Resolve `run_date` from scheduled time in `Asia/Kolkata`; pull the BSE debt bhavcopy. Use `cron(0 20 ? * MON-FRI *)` with timezone `Asia/Kolkata` and flexible time window disabled. This weekday schedule does not exclude exchange holidays. |
| `nsdl-bond-data` | External CloudEvents message in ingress SQS; no recurring schedule | Require `data.inputs.isin_code`; execute the complete configured NSDL API job set for that ISIN and store separate JSON files named with the ISIN and job suffix. |
| `daily-icdm` (decision 0006) | EventBridge Scheduler → ingress SQS at 20:05 IST, Monday through Friday (`cron(5 20 ? * MON-FRI *)`, `Asia/Kolkata`) | As `daily-bhavcopy`, from the same archive URL, but extracts the `icdm` member: BSE's reported over-the-counter trades, which data-processing-service uses to decide whether a bond's `fgroup` close includes accrued interest. An independent event: its own run, deduplication baseline, manifest and processor job, so a missing `icdm` member or a failed run never affects `daily-bhavcopy`. The same holiday policy applies (404 is final; a manual run with the original `run_date` recovers). |

Manual run/rerun APIs remain available for both events. The NSDL configuration above includes all six jobs from the functional specification, each producing a separate ISIN-prefixed JSON file. A single-job event follows exactly the same lifecycle as a multi-job event.

Agreed NSDL no-record policy (2026-10-12): NSDL answers HTTP 400 with JSON `{"message":"No Record Found",...}` when an ISIN has no data for an endpoint (observed for `listings` on unlisted ISINs). For a JSON job, a 400 whose body (at most 4 KiB) is JSON with that `message` (trimmed, case-insensitive) is not a source error: the body is validated and stored unchanged as the job's file, the attempt records status code 400 without an error code, and the run continues to handoff. The processor treats the absent paths as "no update". Any other 400 remains `SOURCE_HTTP` without retry.

Agreed BSE holiday/missing-file policy: run at 20:00 IST every Monday through Friday, including exchange holidays; no holiday calendar is applied. If the source returns HTTP 404, record the job and run as failed without retrying that deterministic response, and do not hand off to the processor. Recovery requires a manual rerun preserving the original `run_date`; there is no automatic next-day recovery or fallback to a previous trading day's file. Transient source failures retain the standard bounded retry policy.

Expected business trigger chain: after bhavcopy is pulled and processed, the surrounding system checks whether each ISIN is already present and publishes an NSDL request for missing ISINs. This produces an initial high-volume batch, expected to decrease as ISIN coverage grows. For this service, those requests remain external ingress events; the existing design does not add ISIN master-data lookup or processor-completion polling to the puller. Size and test for burst arrivals, including an initial batch near 10,000 events, rather than assuming evenly distributed daily traffic. There is no strict batch completion latency target. Favour conservative queue-consumer concurrency, reliable processing, and verified upstream limits; validate that backlog drains within queue retention and monitor oldest-message age. Per-source timeouts, ownership deadlines, and bounded retries still apply.

ZIP job response configuration:

```yaml
response:
  format: zip
  extraction:
    member_path: "reports/prices_{run_date:yyyyMMdd}.csv"
    format: csv
```

Validation rejects duplicate IDs, undeclared variables, executable expressions, unsupported methods/formats, invalid limits, and schedules without all required inputs or defaults. Host and scheme are fixed configuration; runtime values cannot replace them. Encode path and query values in their respective URL contexts. ZIP member paths are not URL-encoded.

GitHub Actions compiles YAML and environment overlays into one canonical effective configuration. Package that revision with every Lambda and feed the same artifact to Terraform. Terraform uses `yamldecode` and `for_each` to create enabled schedules; no console-managed duplicate schedules. Deployment ordering and backward-compatible config readers must allow queued requests to finish against their stored snapshot.

Agreed: keep the processor URL configurable through `processor.url` in the version-controlled environment overlay; no real endpoint is required to start implementation. The processor URL is a placeholder initially. While `processor.enabled: false`, successful downloads produce a manifest and then fail with `PROCESSOR_NOT_CONFIGURED`; they never create a false 202 acceptance or deduplication baseline. A later explicit delivery retry can select the newly deployed processor configuration and records that change in its snapshot.

The BSE download URL is repository-managed configuration: combine `request.url_template` with `file_name`, rendered from the resolved `run_date`. Use the scheduled occurrence's Asia/Kolkata date, not the worker's current date; manual runs can supply a historical `run_date`. The agreed source pattern is `https://www.bseindia.com/download/BhavCopy/Debt/DEBTBHAVCOPY{run_date:ddMMyyyy}.zip`. For 21 September 2026 this resolves to `DEBTBHAVCOPY21092026.zip`. Preserve the archive filename in S3; prefix the extracted CSV filename with the event's `exchangeName`.

The supplied 21 September archive was downloaded and inspected: it contains `fgroup21092026.csv`, `icdm21092026.csv`, and `wdm21092026.csv`. Agreed selection for `daily-bhavcopy`: extract only `fgroup{run_date:ddMMyyyy}.csv`, using the same resolved run date as the archive URL, and store it as `{exchangeName}_fgroup{run_date:ddMMyyyy}.csv`, taking `exchangeName` from the event inputs and preserving its case. Its manifest contains exactly one processing file entry, referencing the extracted fgroup CSV; the archive, icdm, and wdm files are not processing inputs of this event. If the exact fgroup member is missing, the job fails under the existing ZIP selection policy.

Agreed selection for `daily-icdm` (decision 0006): the same archive and run date; extract only `icdm{run_date:ddMMyyyy}.csv` and store it as `{exchangeName}_icdm{run_date:ddMMyyyy}.csv` with the same input and case rules. Its manifest contains exactly one processing file entry, referencing the extracted icdm CSV, and nothing else. If the exact icdm member is missing, that job fails under the same policy; the `daily-bhavcopy` run of the same date is a separate run and is unaffected. The file's trailing blank lines and `NOTE:-` record are delivered as BSE wrote them; data-processing-service's contract skips them. Because that record holds a bare double quote, which strict CSV rejects, the job sets `extraction.footer: bseNote` (footer rule, section 10).

Per-event limits ([decision 0005](../decisions/0005-pace-nsdl-under-bot-protection.md)). An event may override `pull_concurrency` (0–10; 0 keeps the default) and `content_type_retry_seconds` (0–300) under `limits:`; a run uses its event's values, pinned in the admitted snapshot. `nsdl-bond-data` sets `pull_concurrency: 1` and `content_type_retry_seconds: 45`, because NSDL's bot protection answers a burst of requests with an HTML page. With a positive `content_type_retry_seconds`, a response whose media type is wrong or missing for a CSV, JSON or ZIP job is a retryable `SOURCE_CONTENT_TYPE` source failure, retried no sooner than that wait within `source_max_attempts`; without it the failure stays final, so BSE, which sets none, still fails at once on a holiday's missing file. Limits apply to runs admitted after the release that carries them. `pull_concurrency` bounds one run; the Pull queue's `maximum_concurrency` bounds the service. An NSDL run that overruns the 840-second pull budget is interrupted and retried like any other (decision 0005).

## 6. Trigger and snapshot contracts

Agreed contract: CloudEvents 1.0 structured JSON is the canonical event envelope. External producers place it in the SQS message body. AWS-native CloudWatch Events/EventBridge envelopes are also accepted through the adapter below; they are not themselves CloudEvents.

```json
{
  "specversion": "1.0",
  "id": "evt_001",
  "source": "urn:bond-platform",
  "type": "com.bondplatform.data.pull.requested.v1",
  "time": "2026-09-26T10:00:00Z",
  "subject": "isin/INE831R08076",
  "datacontenttype": "application/json",
  "data": {
    "schema_version": 1,
    "event_type": "nsdl-bond-data",
    "inputs": {"isin_code": "INE831R08076"}
  }
}
```

Require the CloudEvents attributes `specversion`, `id`, `source`, and `type`; this service additionally requires RFC3339 `time`, `datacontenttype: application/json`, and the illustrated `data` schema. `subject` is optional; `data.inputs` is authoritative for the ISIN. Validate the supported type and payload version before admission. The envelope version and business payload version are independent.

Map `source` to the internal producer namespace, `id` to `event_id`, `time` to `occurred_at`, and `data.event_type`/`data.inputs` to the existing domain fields. Hash the canonical pair `(source, id)` for external request identity. Preserve both values on retries; never use the SQS message ID or receipt handle as business identity. Request lookup uses the URL-encoded source as its producer parameter.

### AWS transport adapters

- **SQS:** unwrap each Lambda `Records[].body`, then validate its CloudEvents JSON or normalize a supported native EventBridge envelope. Preserve transport metadata separately from the canonical request payload so delivery-attempt metadata cannot create payload conflicts.
- **EventBridge Scheduler:** Terraform supplies a CloudEvents target payload to ingress SQS. Set `source` to `<aws.scheduler.schedule-arn>` and both `id` and `time` to `<aws.scheduler.scheduled-time>`. Populate `data.event_type` and `data.inputs` from YAML and include `data.schedule_arn` and `data.scheduled_time` using the same placeholders. Thus `(source, id)` identifies one scheduled occurrence. Do not use Scheduler execution ID or attempt number for identity.
- **CloudWatch Events / EventBridge rules:** target ingress SQS with the native event envelope. For native scheduled events (`source: aws.events`, `detail-type: Scheduled Event`), map the configured rule ARN from `resources` to CloudEvents `source`, and event `time` to both `id` and `time`. A repository-managed rule-ARN mapping supplies `data.event_type` and configured inputs because native scheduled-event `detail` can be empty. For other native events, require an explicit repository-managed mapping of account, region, source, and detail-type to an event definition and input fields; derive the CloudEvents source as `urn:aws:eventbridge:{account}:{region}:{source}`, preserve the native `id` and `time`, and map approved detail fields into `data.inputs`. Reject unmapped events. Preserve the original envelope in the snapshot.

All three paths use the same admission logic and retain ingress SQS buffering/recovery. New service schedules use EventBridge Scheduler; native scheduled-rule support accommodates existing CloudWatch Events rules without creating duplicate schedules. The manual REST API retains its documented request body and normalizes into the same domain model. Only that API exposes `force` in v1. Resolve date inputs from logical event/scheduled time, never from later SQS delivery time.

### BSE scheduled event: exchange name, no ISIN

Agreed: the BSE scheduled event carries `exchangeName` and requires no ISIN. This supersedes the earlier empty-business-input decision. Terraform supplies the following payload inside the Scheduler CloudEvents envelope. For a CloudWatch Events/EventBridge rule, configure its target input transformation to supply the same payload while preserving rule identity and scheduled time; do not rely on an empty native `detail` for this job.

```json
{
  "schema_version": 1,
  "event_type": "daily-bhavcopy",
  "inputs": {"exchangeName": "BSE"}
}
```

`exchangeName` is required, validated as a nonempty filename-safe value, and read from event inputs rather than hardcoded in acquisition logic. Manual BSE requests also provide it. CloudEvents `subject` is omitted for BSE. Admission resolves `run_date` from the scheduled occurrence's `time` in `Asia/Kolkata`, then renders the archive URL, selected member path, and output filename. For 21 September 2026 with `exchangeName: BSE`, download `DEBTBHAVCOPY21092026.zip`, select `fgroup21092026.csv`, and store `BSE_fgroup21092026.csv`, even if queue delivery occurs after midnight. Only NSDL requires `data.inputs.isin_code`.

Admission stores an immutable snapshot before execution, containing:

- Original event ID/type, producer, inputs, and logical trigger time.
- Resolved inputs, resolved URLs/member paths and configured filename templates, required job list, and contracts.
- Trigger source, schedule identity or manual request identity, correlation ID.
- Configuration revision, processor target, limits, `force`, parent run, and run mode.
- Original and resolved configuration, with a schema version for future readers.

Repeated request keys with identical payloads return their original run mapping. A reused key with a different payload returns `409` or records an invalid SQS trigger. A fresh trigger with the same execution key joins the active run and gets its ID; record that join as an immutable trigger receipt. It does not change the active run's force flag or configuration.

## 7. S3 object layout and lifecycle

```text
artifact-bucket/
  runs/{run_id}/downloads/{job_id}/{attempt}/{source_filename}
  runs/{run_id}/raw/{job_id}/{attempt}/{raw_filename}
  runs/{run_id}/manifest.json

state-bucket/
  runs/{run_id}/snapshot.json
  runs/{run_id}/history/{sequence-020d}.json
  runs/{run_id}/pulls/{job_id}/attempts/{attempt}/started.json
  runs/{run_id}/pulls/{job_id}/attempts/{attempt}/finished.json
  runs/{run_id}/pulls/{job_id}/result.json
  runs/{run_id}/delivery/{attempt}/started.json
  runs/{run_id}/delivery/{attempt}/finished.json
  requests/{request_key}/intent.json
  requests/{request_key}/resolution.json
  listings/{event_type}/{yyyy-mm-dd}/{created_at}-{run_id}.json
  coordination/{execution_key}.json
  acceptance/{execution_key}/{run_id}.json
```

All objects except `coordination/` are created conditionally with `If-None-Match: *`. On collision, read and verify the existing record; an identical retry is a no-op, differing bytes are an integrity error. S3 ETags are opaque concurrency tokens, not our SHA-256 content hashes.

Direct responses may use the same object as their download and raw artifact to avoid a second copy. ZIP jobs preserve the archive and selected member independently. Multipart uploads have bounded buffers, are aborted on failure, and have a lifecycle rule to remove abandoned uploads after one day. Successful manifests only reference completed, validated objects.

### Source filename preservation

Preserve the source filename instead of renaming every file to `data.csv`, `data.json`, or `response.*`:

- For direct CSV/JSON and downloaded ZIP archives, use the basename of the resolved source URL path when it has the configured format's extension (case-insensitive match), preserving the filename's case. Exclude the query string and fragment; percent-decode the final path segment once.
- JSON API jobs for ISIN events must configure `response.filename_template` using the event's `isin_code` and a job-specific suffix, for example `{isin_code}_isin-details.json` and `{isin_code}_credit-ratings.json`. This explicit template takes precedence over URL/header filenames. Resolve it from validated event inputs at admission and persist the resulting filename in the snapshot; reruns preserve that name. For `isin_code: INE831R08076`, the details output is `INE831R08076_isin-details.json`.
- Filename templates use the same declarative input substitution as URL templates, without URL encoding or executable expressions. Reject undeclared variables, unsafe resolved filename segments, and extensions inconsistent with the configured format. An invalid explicit template fails admission rather than silently falling back.
- Without an explicit template, if the URL has no usable filename, use a valid matching filename from the HTTP `Content-Disposition` header (`filename*` preferred over `filename`). If neither supplies one, use `{job_id}.{format}` for filename-less APIs that do not require ISIN naming.
- For extracted ZIP inputs, an explicit `response.extraction.filename_template` overrides the stored output basename without changing member selection. BSE uses `{exchangeName}_fgroup{run_date:ddMMyyyy}.csv`. Resolve and validate it at admission against the extracted format and save it in the snapshot. Without that template, use the basename of the configured selected member path, for example `reports/prices_20260924.csv` becomes `prices_20260924.csv`. Preserve the archive's own source filename separately under `downloads/`.
- Accept only a single safe filename segment: reject empty names, `.`/`..`, path separators, and control characters. An unusable URL/header candidate falls through to the next naming source. Existing ZIP member-path validation still applies before taking its basename.
- Run, job, and attempt prefixes prevent collisions even when different jobs return the same filename. Record the chosen name and actual S3 key in the pull result; manifests reference that actual key. Filename-only changes do not alter content deduplication.

Examples:

```text
runs/run_101/downloads/debt-bhavcopy/1/DEBTBHAVCOPY21092026.zip
runs/run_101/raw/debt-bhavcopy/1/BSE_fgroup21092026.csv
runs/run_101/raw/isin-details/1/INE831R08076_isin-details.json
runs/run_101/raw/credit-ratings/1/INE831R08076_credit-ratings.json
runs/run_101/downloads/prices/1/prices_20260924.zip
runs/run_101/raw/prices/1/prices_20260924.csv
```

Apply 30-day lifecycle expiry to run artifacts, run state, listings, and request receipts. S3 expiry is asynchronous; APIs treat records older than the retention window as unavailable. Request-key idempotency is guaranteed for that 30-day window. Manual delivery retry checks actual file availability and returns `410` if artifacts have expired; a full rerun is then required.

Exclude coordination and acceptance metadata from the general lifecycle. Retain the latest accepted compact evidence per execution key. The reconciler may delete superseded acceptance records after 30 days under the same ownership protocol; do not put a blanket expiry on this prefix. This preserves hashes even after old artifacts disappear. Long-lived evidence contains fingerprint, contracts, revision, and acceptance time, not a promise that old files remain readable.

Agreed (2026-10-18): the standard service teardown (`Destroy service` workflow) destroys the runtime but keeps the artifact and state buckets, their settings, and their Terraform state, so accepted fingerprints survive a teardown and redeploy. Deleting those buckets is a separate explicit operation. See the [runbook](../runbook.md#tearing-down).

## 8. Coordination and append-only state

### Coordination document

One small mutable object per execution key contains:

```json
{
  "schema_version": 1,
  "generation": 12,
  "active_run_id": "run_101",
  "phase": "pulling",
  "owner_token": "lambda-invocation-id",
  "owner_deadline": "2026-09-24T10:15:30Z",
  "last_sequence": 2,
  "pending_transition": null,
  "dispatch": {"queue": "pull", "state": "claimed"},
  "accepted_baseline": {
    "run_id": "run_099",
    "dataset_fingerprint": "sha256:...",
    "acceptance_key": "acceptance/key/run_099.json"
  }
}
```

Create with `If-None-Match: *`; update with `If-Match: <last ETag>`. A precondition failure means reread and reevaluate, never overwrite blindly. Keep an idle coordination object after completion instead of deleting it, preserving generation and baseline. S3 has no cross-object transaction; the following protocols close gaps explicitly.

### Admission and durable dispatch

1. Conditionally create the request intent with candidate run ID and normalized request. Concurrent admission of the same request converges on that intent. A completed immutable resolution maps it to the actual run, which may be an existing run instead of the candidate.
2. Claim the execution object by conditional write. Embed enough admission intent to rebuild the snapshot and listing after a crash. If an active run already exists, persist the join decision instead. Serialize admission decisions through a pending admission intent in coordination; finish its immutable request resolution before allowing a later admission or terminal release to supersede it. This prevents concurrent redeliveries from resolving the same request to different runs.
3. Persist snapshot, initial history, and listing idempotently. The reconciler repairs partially completed admission.
4. Record pending dispatch in coordination before sending a run-ID message to Pull SQS.
5. Sending and recording success cannot be atomic. A recovery pass resends pending dispatch; consumers claim the phase conditionally, so duplicate messages do not execute the job twice.

Unresolved request receipts are reconciled against coordination. An API timeout after acceptance is safe to retry using the same idempotency key. No successful API response is returned before a recoverable admission intent exists.

The reconciler paginates coordination and unresolved-request prefixes, with a bounded scan budget and a persisted scan cursor under its own coordination key. At initial low volume this avoids another index service. Scan cost and recovery delay grow with retained keys; monitor both before expanding traffic. Ordinary read APIs do not perform recovery mutations.

### Append-only transition commit

Exactly one phase owner commits run-level transitions. Parallel pull workers own separate per-job attempt paths and report results to that coordinator.

1. Conditionally reserve the next sequence and full transition payload in `pending_transition`.
2. Create the immutable history object for that sequence.
3. Conditionally finalize the new coordination phase and clear pending intent.

The next writer must finish pending intent before doing anything else. The API treats a reserved transition as committed only once its immutable object exists. Recovery can create that object from the stored payload and finish step 3. Do not infer order from wall-clock timestamps or use one shared appendable file.

### Ownership and expiry

Workers claim a phase with an invocation token and a deadline derived from the invocation's hard Lambda deadline plus a grace period. Never transfer ownership before that deadline, even if heartbeats stop. This favors waiting over concurrent side effects. Conditional ownership checks are required before manifest publication, phase changes, and HTTP attempt admission.

The reconciler completes already-persisted intents first. If a pulling invocation expires without a durably completed group, record `failed/WORKER_TERMINATED` for that execution and apply the automatic execution retry protocol below. A worker cannot commit authoritative state with an old generation. Run-specific artifact paths isolate any abandoned partial output.

An expired claim still in `queued` or `delivery_pending` is fenced and republished without treating it as a started source or HTTP attempt. An expired `downloads_completed` owner is fenced; the reconciler reads the pinned snapshot and completed-history fingerprint to finish the unchanged-versus-delivery decision without redownloading. An expired `delivering` owner resumes from immutable submission and attempt records, never resetting the three-attempt budget. If the delivery phase was saved before `submission.json`, it reconstructs the same submission bytes from the pinned handoff history and manifest. Persisted `finished_at + retry_after_seconds` controls the next POST.

### Automatic Pull Lambda execution retries

Agreed: retry a Pull Lambda crash or timeout three times after the initial execution (at most four linked runs). A controlled exit caused by exhausting the group execution budget follows the same policy. This is distinct from the three per-source HTTP attempts and the three processor delivery attempts.

1. Wait until the old invocation's hard deadline plus grace has expired before retrying an abandoned owner. A live coordinator handling a controlled budget exit must stop and join its workers before relinquishing ownership.
   Before creating a child, inspect the original run's immutable per-job outcomes. A durably recorded failed source job completes the run with that failure code and manual guidance, even if the Pull Lambda stopped before reserving its terminal transition. Group-deadline outcomes are recorded as `interrupted/GROUP_BUDGET_EXCEEDED`; canceled, interrupted, or missing outcomes alone do not prove a business failure and retain the automatic retry path.
2. Under the execution-key conditional ownership protocol, reserve a durable retry intent containing the parent failure, root run ID, next retry index, a single generated child run ID, and the original snapshot. Finish this intent before admitting other work; never release the active execution claim between parent and child.
3. Idempotently persist the parent's terminal failure and an immutable child link, create the child snapshot/history/listing, and transfer the active claim to the child with an incremented generation and durable pull dispatch intent. Reconciliation finishes interrupted steps using the same reserved child ID; duplicate recovery or SQS delivery must not create extra children or reset the counter.
4. Publish the child run to Pull SQS through the existing recoverable dispatch protocol. Execute all jobs again with the original resolved date, inputs, exchange name/ISIN, filenames, force flag, and configuration. The new run ID isolates artifacts and attempt records. Do not resume partial downloads or combine files from different runs.
5. Each child has the normal per-job source-attempt budget; this intentional new-run budget is not granted by arbitrary SQS redelivery. On the fourth failed execution (retry index 3), release the claim and expose `EXECUTION_RETRIES_EXHAUSTED` with the underlying crash/timeout reason; subsequent recovery is manual.

Persist the child link at `runs/{parent_run_id}/automatic-retry.json` under the same immutable-write rules and 30-day retention. Run detail exposes the retry root/index, child run ID, and latest chain status so a caller holding the original run ID can follow progress. Request-key resolutions remain mapped to their original run rather than being rewritten. Automatic retries retain the same execution key, so new equivalent triggers join the active child.

The run projection follows at most three child links and validates each child's parent, root, and retry index. During retry-intent repair, a saved link may precede the child snapshot/history; the parent view shows the reserved child but keeps the parent as the latest readable run until the child records exist.

Only crash/timeout execution failures get this automatic full-event retry. Deterministic source errors (including BSE 404 on holidays), validation/ZIP errors, and exhausted ordinary source retries still fail without automatic full-event rerun. If a durable delivery intent or completed-group transition already exists, repair that transition and continue delivery instead of redownloading.

For a delivery invocation interrupted during HTTP, the attempt counts toward the three-attempt budget and its outcome is `unknown`. It may be retried with the same downstream idempotency key. No design here guarantees exactly-once HTTP execution; the downstream endpoint must accept duplicate requests safely.

## 9. Run lifecycle and flow diagram

| State | Meaning |
|---|---|
| `queued` | Accepted and durably scheduled for pulling |
| `pulling` | Required jobs executing |
| `downloads_completed` | All required files validated and stored; manifest ready |
| `delivery_pending` | Changed/forced dataset awaiting HTTP handoff |
| `delivering` | HTTP delivery attempts in progress |
| `completed` | Processor returned 202 and acceptance was durably recorded |
| `skipped_unchanged` | All files match the last accepted dataset; no HTTP call |
| `failed` | Terminal failure with stage, code, message, and retry guidance |

`completed`, `skipped_unchanged`, and `failed` are terminal. Automatic execution retries and manual recovery create new runs linked to their parents; terminal histories are never rewritten.

```mermaid
flowchart TD
    A[Trigger] --> B[Validate and normalize event]
    B --> C{Existing request or active run?}
    C -->|Yes| D[Return existing run ID]
    C -->|No| E[Claim run and save event snapshot]
    E --> F[Enqueue and execute all pulls]
    F --> G{Every pull succeeded?}
    G -->|No| X{Crash or execution timeout?}
    X -->|No| H[Failed: manual rerun required]
    X -->|Yes| Y{Automatic retries used less than 3?}
    Y -->|No| H
    Y -->|Yes| Z[Wait for safe ownership release<br/>Create linked child with original snapshot]
    Z --> F
    G -->|Yes| I[Write complete manifest and fingerprint]
    I --> J{Unchanged and not forced?}
    J -->|Yes| K[Skipped unchanged]
    J -->|No| L[Durable delivery intent and SQS message]
    L --> M[POST manifest location]
    M --> N{HTTP 202?}
    N -->|Yes| O[Append acceptance and update baseline]
    O --> P[Completed]
    N -->|No| Q{Attempts remaining?}
    Q -->|Yes| M
    Q -->|No| R[Failed: manual delivery retry]
```

Preserve per-job success/failure even when the group fails. Never deliver a partial manifest. A failure in one job may cancel remaining work to save resources; record those jobs as canceled, not successful. A full rerun executes every job again.

## 10. Acquisition and resource limits

### HTTP and validation

- Reuse an HTTP client with connection pooling; bound request duration, redirects, and downloaded bytes.
- Resolve and validate public destination addresses on each connection and redirect; reject loopback, private, link-local, and metadata endpoints. Runtime inputs cannot inject arbitrary destination URLs.
- Request identity content encoding and reject unsupported content encodings in v1, avoiding accidental decompression changes to preserved response bytes.
- Send the configured `defaults.source_user_agent` on every source request. BSE and NSDL reject Go's and curl's default User-Agents, so the value is a browser User-Agent ([decision](../decisions/0003-browser-user-agent-for-sources.md)). It is pinned in each run's snapshot with the other defaults.
- Verify source TLS against the system roots plus the embedded, fingerprint-pinned GeoTrust G5 intermediate that NSDL omits from its handshake ([decision](../decisions/0004-ship-nsdl-intermediate-ca.md)). Never disable verification. If the system roots cannot be loaded, the Pull Lambda fails at cold start.
- Accept a complete successful response, reject partial-content responses, and verify declared and actual formats. HTML/error bodies are rejected even on HTTP 200.
- Store bytes unchanged; SHA-256 is computed over the raw CSV/JSON file, not parsed or normalized data.
- JSON validation must validate the full stream with bounded token/depth limits, not `ReadAll` or decoding an entire root object. A bounded streaming validator is required; built-in decoder usage must be measured for large individual strings.
- CSV validation checks syntax with configured dialect and bounded field/record sizes.
- Footer rule (2026-12-23 fix, decision 0006): an extracted CSV may set `extraction.footer: bseNote`, the only accepted value, valid only with `format: csv`; only `daily-icdm` sets it. Under it, a record that begins with `NOTE:-` at a record start ends strict parsing; every remaining line must be blank or a comma-free line starting with `NOTE:-` (CRLF or LF; no bare carriage return), each within the record-size bound. A non-footer line after it, a `NOTE:-` line followed by data, or a file with no data record before the footer fails. The rule is resolved into the job (`csv_footer`) at admission; the stored bytes are unchanged. Every other CSV, including `daily-bhavcopy`, keeps the strict rules. CSV has no reliable magic signature; combine content type, explicit HTML rejection, and parse checks. Expected headers and business values remain processor responsibilities.
- Type/format errors, unsafe extraction, and exceeded limits are deterministic and not retried.

### ZIP extraction

**ZIP handoff requirement:** When an event's configured source file has a `.zip` extension, route it through ZIP extraction and select exactly the configured member. Require `response.format: zip` and `extraction.member_path` for that job; reject inconsistent configuration instead of forwarding the archive. Check the URL path extension independently of its query string, case-insensitively. Extensionless ZIP endpoints remain supported through explicit `response.format: zip`; validate actual archive content in every case.

The selected CSV or JSON is the only processing input contributed by that ZIP job. Never include the archive or its other members in the processor's file list. For a single-ZIP event the manifest has exactly one file entry, pointing to the extracted file in S3. For a multi-job event it contains one raw input per job, preserving the agreed complete-event handoff. The processor is not responsible for unzipping.

Download to a unique temporary directory containing the run ID, job ID, attempt number, and a random suffix, preserving the original archive in S3. The implementation uses `/tmp/{run_id}-{job_id}-{attempt}-{random}/`; each attempt owns and removes its directory. Go's `archive/zip` reads the local archive using random access. Match an exact case-sensitive member path; require exactly one regular file. Reject encrypted/corrupt archives, unsafe paths, selected symlinks, and configured limit violations. Stream the selected member through validation/hash into S3; check decompression size, ratio, and checksum during reading. Do not extract the whole archive or recursively unpack members.

A byte-budget semaphore limits total concurrent temporary files, in addition to the job concurrency limit. Unknown content lengths reserve the maximum allowed download size. Clean temporary files on every path; account for warm Lambda reuse. S3 objects and manifests are never considered ready until upload and validation finish.

Acquisition additionally configures JSON nesting depth (128), ZIP directory metadata (8 MiB), and aggregate temporary downloads (3 GiB, leaving headroom within the 4 GiB Lambda filesystem). ZIP central-directory bounds are checked before constructing Go's archive reader, including physical directory boundaries and ZIP64 metadata. Multipart uploads use serial 5 MiB buffers and conditional completion; a collision or uncertain completion reply requires bounded full-byte SHA-256 verification. Cleanup failures retain the disk reservation. Source `Retry-After` values are honored within the execution deadline; cancellation ends the wait. A local disk/S3 failure does not consume another source HTTP attempt.

### Initial configurable deployment values

| Setting | Initial value |
|---|---|
| Pull Lambda | 2,048 MB memory; 4,096 MB temporary storage; 900-second timeout |
| Pull execution budget | 840 seconds; remaining time reserved for state persistence and cleanup |
| Pull execution retries | 3 after initial run (4 executions total), for crashes/timeouts including group budget expiry |
| Concurrent jobs per run | 3, additionally limited by temporary storage budget |
| Admission/API Lambda | 256 MB; 30-second timeout |
| Delivery Lambda | 256 MB; 180-second timeout |
| Reconciler | 256 MB; 60-second timeout; scheduled every 5 minutes |
| Source attempts | At most 3; exponential backoff with jitter within run deadline |
| Delivery attempts | At most 3 per delivery run; 30 seconds per request |
| Queue batch size | 1 initially |
| Queue visibility | At least 6 × consuming Lambda timeout; no batching window initially |
| Queue retention / DLQ | 4 days / 14 days; infrastructure redrive threshold initially 5 |

All values are tunable. Admission checks obvious configurations that cannot fit storage limits; runtime deadlines remain authoritative. Standard Lambda supports up to 10,240 MB of `/tmp` storage and a 900-second execution limit. Queue visibility recommendations and these AWS bounds are documented in the references.

## 11. Manifest, fingerprint, and processor contract

Cost tuning applies across acquisition, state, and delivery: keep on-demand execution and the initial arm64 architecture, avoid provisioned concurrency, and benchmark memory/duration combinations against cost per completed event. Lower concurrency controls request pressure but does not by itself establish lower total cost. Measure S3 request volume from history writes, run projections, and recovery scans at the initial 10,000-event scale; retain bounded scans and avoid frequent status polling. Reuse direct-response objects where supported, stream data, and emit bounded operational logs without full response bodies. Preserve required history, acceptance evidence, retries, and real-dependency test gates. All initial resource values remain provisional until measured; do not claim that minimum memory or the S3-only design is automatically cheapest.

```json
{
  "specversion": "1.0",
  "id": "urn:bond-platform:manifest:run_101",
  "source": "urn:bond-platform:service:data-fetch-service",
  "type": "com.bondplatform.dataset.manifest.v1",
  "dataschema": "urn:bond-platform:dataset:nsdl-security",
  "time": "2026-09-27T14:30:00Z",
  "subject": "isin/INE121A07QY9",
  "datacontenttype": "application/json",
  "data": {
    "schema_version": 1,
    "event_type": "nsdl-bond-data",
    "event_id": "evt_001",
    "run_id": "run_101",
    "inputs": {"isin_code": "INE121A07QY9"},
    "config_revision": "sha256:config...",
    "dataset_fingerprint": "sha256:dataset...",
    "files": [
      {
        "job_id": "isin-details",
        "bucket": "data-fetch-service-artifacts",
        "key": "runs/run_101/raw/isin-details/1/INE121A07QY9_isin-details.json",
        "format": "json",
        "sha256": "file-hash",
        "size_bytes": 1234,
        "source_url": "https://www.indiabondinfo.nsdl.com/bds-service/v1/public/isins?isin=INE121A07QY9"
      }
    ]
  }
}
```

The manifest is a CloudEvents 1.0 event. Its `type` identifies the manifest envelope (`com.bondplatform.dataset.manifest.v1`), while `dataschema` carries the stable dataset contract URN used by downstream processing: `urn:bond-platform:dataset:nsdl-security` for the complete NSDL security dataset and `urn:bond-platform:dataset:bse-debt-trades` for the BSE daily trades dataset. `schema_version` versions the manifest data; `dataschema` selects the processor-owned YAML contract. The example shows one entry for brevity; a real NSDL manifest contains all six JSON files. The processor has IAM read access to the artifact bucket; the manifest URI does not grant access by itself.

The v1 dataset-type mapping is fixed and validated at admission:

| Manifest `dataschema` | `data.event_type` | Required file set |
|---|---|---|
| `urn:bond-platform:dataset:nsdl-security` | `nsdl-bond-data` | Six ISIN-prefixed JSON files |
| `urn:bond-platform:dataset:bse-debt-trades` | `daily-bhavcopy` | One exchange-prefixed BSE fgroup CSV |
| `urn:bond-platform:dataset:bse-icdm-trades` (decision 0006) | `daily-icdm` | One exchange-prefixed BSE icdm CSV, `{exchangeName}_icdm{ddMMyyyy}.csv`, with the same `inputs` (`exchangeName`, `tradeDate`) and subject (`exchange/BSE/trade-date/{tradeDate}`) as the bhavcopy |

The `dataschema` URN identifies the dataset meaning and processor rule family. The initial URNs are immutable v1 contracts; an incompatible revision gets a new URN. It is the only contract selector and is present once at the CloudEvent level; file entries never carry a `processing_contract`. `data.dataset_fingerprint` identifies the exact downloaded content set. `id` identifies one immutable manifest event/run; it is not reused across different runs.

For the BSE debt bhavcopy event, the manifest has one processing file entry. The selected member is `fgroup{ddMMyyyy}.csv`, stored under the exchange-prefixed name; the ZIP archive and the `icdm`/`wdm` members are not processing inputs of this event. The `daily-icdm` event's manifest is built the same way with `icdm{ddMMyyyy}.csv` as its one entry (`manifestInputs` and the delivery's submission profile accept it with the BSE input and subject rules; decision 0006). The archive and selected-member values are retained as lineage metadata so the pull can be audited without expanding `files[]`:

```json
{
  "specversion": "1.0",
  "id": "urn:bond-platform:manifest:run_101",
  "source": "urn:bond-platform:service:data-fetch-service",
  "type": "com.bondplatform.dataset.manifest.v1",
  "dataschema": "urn:bond-platform:dataset:bse-debt-trades",
  "time": "2026-09-21T14:30:00Z",
  "subject": "exchange/BSE/trade-date/2026-09-21",
  "datacontenttype": "application/json",
  "data": {
    "schema_version": 1,
    "event_type": "daily-bhavcopy",
    "event_id": "evt_bse_20260921",
    "run_id": "run_101",
    "inputs": {
      "exchangeName": "BSE",
      "tradeDate": "2026-09-21"
    },
    "config_revision": "sha256:config...",
    "dataset_fingerprint": "sha256:dataset...",
    "files": [
      {
        "job_id": "debt-bhavcopy",
        "bucket": "data-fetch-service-artifacts",
        "key": "runs/run_101/raw/debt-bhavcopy/1/BSE_fgroup21092026.csv",
        "format": "csv",
        "sha256": "sha256:file...",
        "size_bytes": 99424,
        "source_url": "https://www.bseindia.com/download/BhavCopy/Debt/DEBTBHAVCOPY21092026.zip",
        "selected_member_path": "fgroup21092026.csv"
      }
    ]
  }
}
```

`key` is the only file location the processor reads. `source_url` and `selected_member_path` are lineage metadata; they are not additional files. A BSE manifest must contain exactly one `files[]` entry, while a complete NSDL manifest contains one entry for each of its six jobs. The raw selected-file hash and the resolved `exchangeName`/`tradeDate` are included in the dataset fingerprint.

Agreed processor integration clarification (2026-09-27): BSE manifests must include both `inputs.exchangeName` and `inputs.tradeDate`, for example:

```json
{
  "exchangeName": "BSE",
  "tradeDate": "2026-01-01"
}
```

This object is the BSE manifest's `inputs` value. Copy `exchangeName` from the resolved event inputs and serialize the already resolved logical `run_date` as ISO `YYYY-MM-DD` in `tradeDate`. Preserve both through retries; never recalculate the date from delivery/worker time. This does not add a required date to the scheduled trigger: the fetch service still resolves its logical run date at admission. The processor applies these manifest values to all CSV rows and checks that they agree with `{exchangeName}_fgroup{ddMMyyyy}.csv`. Keep the resolved manifest inputs in the dataset fingerprint so a different trading date or exchange cannot be treated as an identical processing dataset. NSDL continues to use `inputs.isin_code` without a required trading date.

Compute the dataset fingerprint from canonical JSON containing the dataset `dataschema` URN, event type, normalized inputs, destination identity, and the sorted set of `(job_id, resolved_url, selected_member_path, format, raw_sha256)`. Include processing-relevant configuration, excluding timestamps, run IDs, schedules, retry limits, and temporary object paths. Adding/removing jobs, changing the dataset contract URN, changing a source, or changing the processor destination requires a fresh handoff even if bytes are identical. File entries do not carry a processing-contract field.

Compare against the latest accepted fingerprint for this execution key. No baseline means delivery is required. ZIP metadata changes alone do not count. An unchanged run still validates and stores all current files, but does not advance the accepted baseline.

HTTP request:

Authoritative admission contract: [OpenAPI JSON](data-processing-service-openapi.json) and [OpenAPI YAML](data-processing-service-openapi.yaml), API version 1.0.0 (OpenAPI 3.1.0). These are equivalent representations of one contract and take precedence over earlier draft HTTP examples. Keep both representations semantically identical and validate generated BSE/NSDL submissions and mocked responses against this contract during implementation. It defines the HTTP admission API; the stored manifest still contains `data.files`.

Client requirements: enforce the 65536-byte uncompressed UTF-8 request limit; set `Idempotency-Key` exactly to `data.run_id`; persist the full submission before sending and reuse its ID, time, inputs, and extensions on automatic retries. BSE admission requires `exchangeName: BSE` with an ISO trade date; NSDL subject uses the trimmed, uppercase ISIN. Fingerprints must be `sha256:` followed by 64 lowercase hexadecimal characters. Treat 400/409/413/415 as terminal request errors; retry 429 according to `Retry-After` and 500/503 or transport failures within the existing three-attempt delivery budget. Persist the 202 receipt (`jobId`, `status`, `eventId`, `runId`, `createdAt`, `statusUrl`) and `Location` as acceptance evidence; no mandatory status polling is introduced. S3 validation occurs asynchronously after 202, so admission success does not certify file validity.

```http
POST /v1/event-ingestions
Content-Type: application/cloudevents+json
Idempotency-Key: run_202

{
  "specversion": "1.0",
  "id": "urn:bond-platform:submission:run_202",
  "source": "urn:bond-platform:service:data-fetch-service",
  "type": "com.bondplatform.dataset.manifest.v1",
  "dataschema": "urn:bond-platform:dataset:nsdl-security",
  "time": "2026-09-27T14:30:00Z",
  "subject": "isin/INE121A07QY9",
  "datacontenttype": "application/json",
  "data": {
    "schema_version": 1,
    "event_type": "nsdl-bond-data",
    "event_id": "evt_nsdl",
    "run_id": "run_202",
    "inputs": {
      "isin_code": "INE121A07QY9"
    },
    "manifest": {
      "bucket": "data-fetch-service-artifacts",
      "key": "runs/run_202/manifest.json"
    },
    "dataset_fingerprint": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
}
```

The formal upstream request/response/error contract is [data-processing-service-openapi.json](data-processing-service-openapi.json) (OpenAPI 3.1). HTTP carries the complete CloudEvent with `data.manifest`; the immutable S3 manifest retains the previously agreed CloudEvent with `data.files`. Distinguish their IDs: `urn:bond-platform:submission:{run_id}` for HTTP and `urn:bond-platform:manifest:{run_id}` for the S3 event. A `(source, id)` pair must never identify two different payloads. Retain the same HTTP event, including `time`, across retries. The HTTP reference is `data.manifest.bucket/key`, optionally pinned by `version_id`; it is never a prefix. Dataset URN, source, type, subject, schema version, fetch event ID/type, run ID, inputs, and fingerprint must agree between submission and stored manifest. `job_id` never determines which JSON fields are extracted: the one dataset contract applies all configured paths present in every file.

Admission validates the HTTP envelope and idempotency, then atomically persists the job, immutable admission receipt, pinned processing contracts, and dispatch intent before returning `202`. S3 reads and manifest/file checks run asynchronously. Failures discovered there appear in job status/errors, not as a later HTTP rejection. HTTP request limit is 65536 UTF-8 bytes, separate from source-data limits. Responses use processor camelCase; upstream event data retains snake_case. Replays return the same receipt with admission status `ACCEPTED`, even after processing ends; the status URL provides current state. `Location` and `statusUrl` point to the public read-only job resource. HTTP errors use RFC 9457 `application/problem+json`; see the OpenAPI document for 400/409/413/415/429/500/503 responses and retry rules. POST is authorized by IAM (SigV4 for `execute-api`) on the API Gateway route, and only the fetch Delivery and Reconciler roles may invoke it; the OpenAPI copy's `security: []` and internal-ALB wording predate that decision. Read APIs remain public and unauthenticated.


Only HTTP 202 counts as acceptance. The processor must return 202 only after durable admission and return an equivalent 202 for repeats of an accepted idempotency key. This is a required integration contract, not functionality supplied by the puller. There is no downstream status callback or polling.

After 202, persist immutable acceptance evidence, commit `completed`, and advance the baseline/release the active claim through the recoverable coordination protocol. A crash after the processor accepted but before evidence was saved can cause another HTTP attempt; reuse the same idempotency key. If all attempts have unknown outcomes, fail with `DELIVERY_OUTCOME_UNKNOWN` and leave the old baseline unchanged.

## 12. Sequence diagram

```mermaid
sequenceDiagram
    participant T as Trigger
    participant A as Admission / API
    participant S as S3 State
    participant Q as Pull SQS
    participant W as Pull Lambda
    participant F as Sources / S3 Files
    participant DQ as Delivery SQS
    participant D as Delivery Lambda
    participant P as Processor
    T->>A: Event type, event ID, inputs
    A->>S: Conditional execution claim
    alt Already active
        S-->>A: Existing run ID
        A-->>T: Existing run ID
    else New execution
        A->>S: Snapshot, queued transition, dispatch intent
        A->>Q: Run ID
        A-->>T: Accepted run ID
        Q->>W: Run ID
        W->>S: Claim pulling phase
        W->>F: Fetch required files with bounded concurrency
        F-->>W: Results, hashes, artifact locations
        alt Any pull failed
            W->>S: Append failed, release active claim
        else All pulls succeeded
            W->>F: Write full manifest
            W->>S: Compare accepted fingerprint
            alt Unchanged and not forced
                W->>S: Append skipped_unchanged, release claim
            else Changed or forced
                W->>S: Commit delivery intent
                W->>DQ: Run ID
                DQ->>D: Run ID
                D->>S: Claim delivery and reserve attempt
                D->>P: POST manifest location, idempotency key
                P-->>D: 202 Accepted
                D->>S: Acceptance evidence, completed, baseline
            end
        end
    end
```

SQS send arrows are at-least-once; durable intent and reconciliation cover a crash before or after a send. External SQS producers do not receive a synchronous run-ID response; request lookup provides the mapping.

## 13. Retry and recovery matrix

| Failure | Behaviour |
|---|---|
| Invalid event/configuration | API 400/422; invalid SQS receipt recorded without source calls |
| Source network timeout, 408, 429, 5xx | Up to 3 attempts, jitter and bounded Retry-After |
| Source deterministic 4xx, malformed content, ZIP selection failure | Fail job without retry |
| NSDL JSON 400 "No Record Found" | Store the body as the job's file; not a failure (section 5 NSDL no-record policy) |
| BSE file unavailable (HTTP 404), including exchange holidays | Fail run; no handoff or automatic next-day recovery; manual rerun with original run date |
| One required job fails | Fail group; no processor request; manual full rerun |
| Worker crashes/times out during pulls | After ownership expiry, automatically rerun the complete event in a linked child run; 3 retries after initial execution, then manual recovery |
| Manifest ready but queue send lost | Reconciler republishes delivery intent; no redownload |
| Processor timeout or non-202 | Record result; up to 3 HTTP attempts, then failed |
| Processor is unconfigured | Explicit failure without consuming network attempts |
| Duplicate SQS message | Existing request/phase claim makes it a no-op or resumes safe bookkeeping |
| S3 transient failure | Bounded SDK retries; unresolved work remains recoverable; never mark success without state |
| HTTP accepted, local commit interrupted | Finish persisted acceptance intent; otherwise retry same HTTP idempotency key |
| Artifacts expired before delivery | Fail/410; require full manual rerun |

Reserve each attempt with an immutable `started` record before making the external request. A started attempt without a finished record counts as an unknown attempt, not a free extra retry. Disable hidden HTTP-client retries that would exceed these budgets; SDK retries for AWS storage are tracked separately.

Business failures that are durably recorded are acknowledged to SQS. Return an SQS failure only when durable bookkeeping could not be completed. Queue redelivery and DLQs address infrastructure failures; they do not grant a fresh three-attempt source budget. Reconciliation repairs enqueue gaps and abandoned state, and schedules the bounded crash/timeout execution retries above; it does not automatically rerun failed business events.

### Manual recovery modes

- Full rerun: new run, all jobs execute using the original snapshot and resolved inputs; omitted `force` preserves the original choice, while an explicit boolean overrides only that choice. The operator starts a fresh event to use newly deployed job configuration.
- Delivery retry: new linked run, no source requests, new immutable manifest referring to the original complete files, and a fresh three-attempt delivery budget. Use only for delivery-stage failures, including a failed delivery retry; later retries keep the original raw-file provenance. Reacquire the same execution key and reject stale retry if a newer different dataset has already been accepted; use a full rerun instead. Reconciliation after an interrupted download-completed transition must still dispatch a delivery-only retry even when its fingerprint matches the accepted baseline.
- If the processor URL was a placeholder, delivery retry may explicitly select current processor configuration. Record old/new revision and destination in the retry snapshot.

## 14. REST API

API Gateway HTTP API fronts the Go API Lambda and is reachable only at `https://fetch.kagent.app`; its default `execute-api` endpoint is disabled (2026-10-11). The three POST routes, which start work, require IAM authorization (SigV4 for `execute-api`): callers need `execute-api:Invoke` on the `api_post_invoke_arn` output ([decision](../decisions/0002-iam-auth-for-post-routes.md)). Read routes and `/docs` remain unauthenticated, so anyone with network access can view exposed run history. Request bodies select configured events; they cannot supply arbitrary source URLs, contracts, S3 keys, or processor destinations. Use bounded bodies, pagination, concurrency, and API throttling.

| Method and path | Purpose |
|---|---|
| `POST /v1/events/{event_type}/runs` | Manual run; body `inputs`, optional `force`; optional `Idempotency-Key` header |
| `POST /v1/runs/{run_id}/reruns` | Full rerun from snapshot; body optional `force` |
| `POST /v1/runs/{run_id}/delivery-retries` | Retry failed delivery without downloads; optional `use_current_processor_config` |
| `GET /v1/runs/{run_id}` | Snapshot, derived status, timing, fingerprint, parent, and error summary |
| `GET /v1/runs/{run_id}/history` | Ordered transitions with cursor |
| `GET /v1/runs/{run_id}/pulls` | Per-job results, attempts, errors, and artifact references |
| `GET /v1/runs/{run_id}/delivery` | HTTP attempts and accepted/unknown outcome |
| `GET /v1/events/{event_type}` | Current configured event definition and revision |
| `GET /v1/events/{event_type}/runs?from=...&to=...&cursor=...&limit=...` | Date-bounded run history |
| `GET /v1/events/{event_type}/active?inputs=...` | Active run for normalized URL-encoded JSON inputs |
| `GET /v1/requests/{producer}/{event_id}` | Resolve an external trigger to its run ID |

The client-facing contract is the OpenAPI document [`internal/api/openapi.yaml`](../../internal/api/openapi.yaml), served at `GET /docs/openapi.yaml` with Swagger UI at `GET /docs`; see the [API guide](../api.md). Those two documentation routes are public like the rest of the API.

Successful new admission returns 202 with `{run_id, status, reused:false, status_url}`. Joining an active run returns 202 with `reused:true`; replaying a completed idempotent request returns 200 with its existing result. Distinguish unknown resources (404), expired known resources (410 where evidence remains), conflicting requests (409), invalid input (400/422), and throttling (429).

All POST routes accept an optional `Idempotency-Key`; callers should supply one when retrying timed-out requests. Without it, each submitted request is a new trigger subject to active-run joining and content deduplication. Processor idempotency remains keyed by the resulting run ID regardless of this header.

Run detail includes the immutable event snapshot, not just current YAML. The stored snapshot pins the full configuration so `config_revision` and retries stay exact; the run detail response narrows `config.events` to the run's own definition, adds its `dataschema` (`urn:bond-platform:dataset:bse-debt-trades` for `daily-bhavcopy`, `urn:bond-platform:dataset:nsdl-security` for `nsdl-bond-data`), and includes the stored processor submission once delivery built it. Do not expose raw source response bodies or unbounded HTTP error bodies in API responses.

Listings are partitioned by event type and UTC creation date. Read the immutable listing entries and project status from each run's history. Default range is one day, maximum 30 days, default limit 25, maximum 100. Cursors carry date partition, S3 continuation position, and filter version. Ordering is ascending creation time initially; do not claim database-style arbitrary sorting or efficient global status queries. Repair missing listing entries during reconciliation.

Reconstruction may cost several S3 requests per run. Paginated results and optional short-lived API caching control repeated reads. S3 avoids a database dependency, but cost must be measured; it is not guaranteed cheaper than DynamoDB for frequent status polling.

## 15. Terraform and GitHub Actions

Terraform provisions:

- Private artifact/state buckets, encryption, lifecycle policies, and prefix-scoped IAM.
- Three service-owned SQS queues (ingress, pull, and delivery), each with a DLQ, queue policies, redrive/retention/visibility settings, and Lambda event source mappings. Name the ingress queue `data-fetch-service-ingress` and its DLQ `data-fetch-service-ingress-dlq`. This service's Terraform state is the sole owner of these resources.
- Export `ingress_queue_url` and `ingress_queue_arn` as Terraform outputs for external producers. Scheduler and Admission Lambda reference the created resource directly; `INGRESS_QUEUE_ARN` and `INGRESS_QUEUE_URL` are no longer deployment inputs. External services only publish messages and must not manage this queue or attach unrelated consumers.
- Five Go Lambda functions using `provided.al2023`, initially `arm64`, with pinned build toolchain and SDK dependencies, outside any VPC.
- API Gateway routes, integration permissions, throttling, access logging, and `fetch.kagent.app` custom domain. Use a DNS-validated ACM certificate and Route 53 alias in the existing public `kagent.app` zone, referenced by hosted-zone ID; this stack owns only its alias and certificate-validation records.
- YAML-derived EventBridge schedules targeting ingress SQS, plus the internal recovery schedule.
- Configured EventBridge rule targets/mappings for supported CloudWatch Events/native EventBridge producers. Service Terraform owns the ingress queue policy and grants access to configured producer principals and EventBridge rules as required, using scoped source conditions for rule delivery. Configure Admission consumer and Scheduler sender IAM permissions; external producer stacks manage their own identity permissions to send to the exported queue ARN. Supply external producer role ARNs and any cross-account/KMS requirements during integration.
- CloudWatch log groups with 30-day retention and alarms for retry outcomes, Lambda errors, queue age, and DLQ depth. Metrics for failed runs and expired ownership are the target design and are not yet provisioned (see below).
- Processor read-role permissions or an explicit cross-account bucket-policy integration input.

Each Lambda adapter emits one JSON/CloudWatch Embedded Metric Format outcome per handled request, message, or reconciliation page. The fixed fields are component, operation, outcome, optional durable run/request key, transport request ID, correlation ID, and a bounded error code. The root admitted snapshot sets `correlation_id` to its run ID; linked and automatic child snapshots preserve that root identity. When enabled, adapters read the pinned snapshot within a 100 ms telemetry deadline to log the same correlation ID for parent and child; they skip the lookup when less than 250 ms of invocation time remains. Telemetry lookup failure does not change the business result. Metric dimensions use only component, operation, and outcome. Do not log raw events, URLs, credentials, source/processor bodies, or exception text. Emission failures do not change SQS acknowledgement or API results. PR 10 alarms on retry-outcome counts, Lambda invocation errors, and native SQS DLQ depth and oldest-message age (which covers pending delivery age). State-derived failed-run and expired-ownership metrics are not yet emitted by the handlers; their metrics and alarms remain open work and no alarm has a notification target yet.

Run Lambdas outside any VPC. Public BSE/NSDL sources, the processor API Gateway hostname, S3, SQS, and CloudWatch Logs are reached over their public HTTPS endpoints. The Delivery Lambda signs the unchanged processor request with SigV4 for `execute-api`, and the Delivery and Reconciler roles (the Reconciler resumes interrupted deliveries) can invoke only the processor submission route. A `403` is a terminal authorization failure, not a retryable processor response. Artifact buckets remain private. The configured processor must be reachable before enabling real handoff.

GitHub Actions workflow:

1. Pull requests: format/lint, configuration validation, unit tests with statement coverage strictly greater than 95%, mocked API integration/contract tests, Go build, and Terraform format/validate. Run Terraform plan in a trusted context with AWS access. Unit coverage and mocked integration checks are required merge gates; live production smoke tests do not run untrusted PR code.
2. Main branch: build immutable Lambda packages and effective-config artifact identified by Git SHA.
3. Authenticate to AWS using GitHub OIDC and repository/environment-scoped role trust. Read the role ARN from the `AWS_ROLE_TO_ASSUME` repository secret and `AWS_REGION` from GitHub repository/environment variables; resolve the region with `${{ vars.AWS_REGION || 'ap-south-1' }}` and pass the same resolved region to AWS credential setup, Terraform backend initialization, and the Terraform AWS provider.
4. Require the unit/coverage and mocked integration gates for the exact deployment commit, then apply reviewed Terraform changes and deploy the matching Lambda/config revision. Also execute the real-AWS integration suite described below before deployment promotion.
5. Suspended (2026-10-11, owner decision): the release no longer runs a smoke suite after `apply` while the suite is redesigned; a successful `apply` does not prove live source retrieval or processor acceptance. The original requirement follows. Run mandatory post-deployment smoke tests against the deployed API, SQS/S3 resources, actual BSE/NSDL endpoints, and the configured real processor endpoint. Deployment success requires these tests to pass; mocks cannot satisfy this gate. Publish test reports and smoke run IDs as workflow artifacts. A failed smoke test marks the deployment workflow failed and prevents release promotion; it does not automatically roll back already-applied infrastructure.

Provide GitHub Actions jobs for unit/coverage, mocked API integration, real-AWS integration, build/deploy, and real-endpoint smoke testing. Run the smoke suite after each production deployment (suspended, see step 5) and expose a `workflow_dispatch` entry point for reruns. Preserve reports on failure as well as success. Missing processor configuration or required smoke inputs fails the smoke preflight explicitly; do not silently skip the gate or report a successful release. Code validation and packaging can proceed while those integration inputs are pending.

Bootstrap the remote Terraform state bucket separately; do not place Terraform state under the 30-day runtime lifecycle. GitHub Actions assumes the user-provided AWS deployment role through OIDC; supply its ARN via the repository secret `AWS_ROLE_TO_ASSUME`. The role must trust the selected GitHub repository/environment and have permissions for the Terraform deployment. Role creation is not part of the service deployment when the role is already provided. Serialize deployments per environment. Roll back code and configuration together. No repository or AWS resources are created by this design document.

## 16. Verification plan and acceptance criteria

### Unit tests and coverage gate

- Require aggregate Go statement coverage **strictly greater than 95%** from unit tests alone. Exactly 95% fails. Compute the weighted ratio from covered/total statements in the coverage profile, not rounded display output or an average of package percentages.
- Instrument all authored production Go packages, including Lambda adapters and packages with no tests. Exclude only test code, generated code, and third-party/vendor code; keep any exclusions explicit and reviewable. Integration or smoke coverage must not inflate the unit-test result.
- Use `go test` with the race detector and an atomic coverage profile over the complete production package list. Run tests with injected clocks, IDs, storage/queue interfaces, and HTTP clients so retry, timeout, and conflict scenarios are deterministic. Upload the coverage profile and readable report to GitHub Actions.
- Cover input normalization, event adapters, filename/date templates, ZIP member selection, streaming validation, hashes/deduplication, state transitions, ownership fencing, retry budgets, and recovery. Coverage is a minimum gate alongside behavioural assertions, not a substitute for them.

### API integration tests with mocked dependencies

- Exercise the real HTTP handlers/router and application services together using an HTTP test server. Mock external source/processor endpoints and AWS storage/queue boundaries with controllable test doubles; do not mock the domain logic under test.
- Cover every REST route: admission, status/history/listings, request lookup, manual rerun, and delivery retry. Assert response bodies/status codes, persisted snapshots, queued work, exact filenames, manifests, and processor requests. Include invalid inputs, conflicting idempotency keys, expired artifacts, pagination, duplicate events, force, and partial group failures.
- Drive the actual SQS/CloudEvents adapters and worker handlers with representative messages. Simulate source timeouts/429/5xx/404, malformed CSV/JSON, ZIP failures, processor 202/non-202/unknown outcomes, and interrupted state/dispatch commits. Verify the four-execution crash/timeout limit separately from source and delivery budgets.
- Run on every PR and deployment commit without real endpoint credentials or dependence on public-source availability. A failed assertion blocks merge/deployment.

### Real-endpoint smoke tests

- Run through GitHub Actions against the deployed production service using a BSE date selected by the availability policy below, a configured valid NSDL ISIN (`SMOKE_NSDL_ISIN`), and the configured processor URL/read identity. Keep test IDs unique and label workflow reports with the commit and resulting run IDs. Use genuine source data suitable for the processor's normal idempotent ingestion; no fabricated production business records.
- BSE smoke availability policy: capture today's date in `Asia/Kolkata` once when the smoke suite starts. Trigger a manual run with `exchangeName: BSE` and that explicit `run_date`. If it fails specifically because the archive is unavailable (HTTP 404, recorded by the service as job error code `SOURCE_NOT_FOUND`; other non-200 statuses are `SOURCE_HTTP`), try the immediately preceding weekday, then continue backwards through weekdays up to three fallback dates by default (four candidate dates total). Expose `SMOKE_BSE_FALLBACK_WEEKDAYS`, default 3 and minimum 3. Skip Saturday/Sunday when generating fallback dates; do not assume a weekday is an exchange trading day. Each candidate is a fresh manual event with a distinct idempotency key, not a rerun that changes an existing snapshot. Stop at the first successful complete run. Validate the actual download, extraction, exchange-prefixed filename, private S3 object, manifest, and processor handoff using that candidate's date.
- Advance to an earlier date only for explicit source-file unavailability. Timeouts/429/5xx retain their bounded source retry policy; exhausted retries, malformed ZIP/CSV, missing fgroup member, permission failures, and processor failures fail the smoke suite rather than being hidden by date fallback. If no candidate file is available, fail with a report of every attempted date and outcome. A successful fallback report must clearly identify the selected date and that today's file was unavailable. This smoke-only policy does not change production scheduling, BSE 404 failure handling, or the original-date semantics of manual/automatic reruns.
- Send an NSDL CloudEvent to the actual ingress queue using the configured ISIN. Resolve its run through request lookup, poll to a terminal state with a bounded timeout, and validate all six real responses and their ISIN-prefixed artifact names. Verify that the deployed BSE schedule has the agreed expression, timezone, and enabled state without waiting for its next firing.
- Include at least one manual `force: true` execution to ensure content deduplication cannot bypass the real processor call. Require a recorded HTTP 202, completed status, correct manifest/file references, and the configured S3 read-access integration. A 202 establishes durable processor admission only; do not claim downstream business processing has finished.
- Dependency unavailability, invalid/expired fixtures, missing configuration, or an exceeded polling deadline fails the smoke job with diagnostics. Polling accommodates the configured run/retry deadlines; do not automatically replay the entire smoke suite to hide failures. The manual workflow can rerun it after recovery.

### AWS integration and resource validation

Use GitHub Actions to provision disposable, isolated AWS test resources and validate actual SQS delivery, IAM, S3 conditional-write conflicts, and interrupted execution recovery. These temporary fixtures are not a persistent dev deployment. Clean them up in an always-run job; isolate destructive fault injection from production queues and state. Check lifecycle rules through configuration assertions rather than waiting 30 days. Run load/resource tests through a dedicated workflow before increasing production limits.

### Behavioural acceptance criteria

Tests should target failure behaviour and externally observable contracts:

1. Concurrent equivalent triggers create one active run; all callers resolve to its ID.
2. SQS redelivery after terminal completion does not create a new run within the receipt-retention window.
3. A required pull fails: no delivery occurs; a manual rerun executes the complete group.
4. Any file changes: delivered manifest contains all required files. All unchanged: no HTTP call. Force: HTTP call occurs.
5. ZIP metadata-only change does not alter raw fingerprint; missing/duplicate members, path traversal, corrupted CRC, and extraction limits fail deterministically.
   A single-ZIP event with several archive members sends a manifest with exactly one extracted-file entry; the ZIP and unselected members are absent from processing inputs.
6. Kill execution between each conditional state operation, immutable write, and queue send; reconciliation converges without overwriting history or launching duplicate active work.
7. Processor accepts but the connection/worker fails: retry uses the same idempotency key and never claims exactly-once delivery.
8. Three unsuccessful HTTP attempts produce terminal failure; delivery retry reuses files without refetching.
9. Expired run objects return appropriate API results; retained baseline still skips unchanged data after 30 days.
10. Date-partition listing pagination has no missing/duplicate entries on a fixed dataset; snapshots remain accurate after YAML changes.
11. Load tests measure peak memory, temporary disk, CPU duration, and group completion time with large ZIPs and slow endpoints before raising limits.
12. Kill Pull Lambda during multiple jobs and across each retry-transition write: verify one child per failed execution, no overlapping owners, preserved dates/inputs, at most four executions, followable parent/child history, and no partial delivery. Confirm 404/validation failures do not enter this retry chain.
13. Validate IAM, SQS redelivery, S3 conditional-write conflicts, and lifecycle configuration against a disposable AWS environment; local emulation alone is insufficient for those guarantees.
14. Decision 0006 (`daily-icdm`): the configuration check accepts the event only with dataset `urn:bond-platform:dataset:bse-icdm-trades`; a run extracts exactly `icdm{ddMMyyyy}.csv` and stores `BSE_icdm{ddMMyyyy}.csv`, its manifest holds that one file with the BSE inputs and subject, and the submission names the new URN and `daily-icdm`; a manifest with another file name, a second file, or the fgroup file is refused; an archive without the `icdm` member fails the run (missing member) and leaves `daily-bhavcopy`'s run and baseline untouched; the two events' fingerprints and baselines are independent; Terraform creates two schedules (the precondition accepts exactly `daily-bhavcopy` at 20:00 and `daily-icdm` at 20:05 IST, both `exchangeName: BSE`), both governed by `enable_bse_schedule`; the smoke runner checks both schedules; the client OpenAPI 1.1.0 lists `daily-icdm`.
15. CSV footer rule (2026-12-23): a trimmed copy of BSE's real `icdm01102026.csv` (trailing blank lines and `NOTE:-"…"` record) fails strict validation and passes under `bseNote`, and a `daily-icdm`-shaped fetch stores it byte-identical; data after a `NOTE:-` line, a non-blank non-`NOTE:-` footer line, a comma in a `NOTE:-` line, a footer-only file and an over-limit footer line fail; configuration rejects any other footer value or a non-CSV footer, and resolves `bseNote` for `daily-icdm` only.

## 17. Remaining deployment inputs

These are implementation/deployment inputs, not changes to the agreed architecture:

- Agreed GitHub repository: https://github.com/maverickuser/data-fetch-service.
- Deployment role: user-provided AWS role (ARN kept out of the repository) for GitHub Actions OIDC, supplied through the repository secret `AWS_ROLE_TO_ASSUME` during workflow setup. A standalone AWS account ID is not needed to finalise the LLD; Terraform can discover it through the authenticated AWS provider.
- AWS region: configurable through the GitHub repository/environment variable `AWS_REGION`, defaulting to `ap-south-1` (Mumbai).
- Deployment environment: `prod` only, using `config/environments/prod.yaml` and the GitHub Actions `prod` environment. Serialize all production deployments through one concurrency group.
- Ingress SQS: created and owned by this service's Terraform, dedicated to data-fetch-service, and deployed in the Lambda region. Both NSDL producer messages and BSE Scheduler messages use it. Terraform owns its DLQ, access, visibility, and retention configuration and exports its URL/ARN. Remaining integration input: external producer identities for send permissions; no externally supplied queue is required.
- Agreed resource prefix: `data-fetch-service`, without region, account ID, or environment suffixes. Artifact bucket: `data-fetch-service-artifacts`; state/history bucket: `data-fetch-service-state`; separate Terraform backend bucket: `data-fetch-service-terraform-state`. Queues and Lambda functions use descriptive suffixes under the same prefix. Bucket name availability must be checked during deployment; a collision requires an explicit naming adjustment, not an automatically appended account/region suffix.
- Processor deployed in the same account at `https://processing.kagent.app/v1/event-ingestions`; processor read identity for manifests/files. The fetch Delivery role invokes that route with SigV4.
- Existing public `kagent.app` hosted-zone ID for the `fetch.kagent.app` ACM certificate validation and alias; the zone itself remains externally owned.
- Real-endpoint smoke inputs: `SMOKE_NSDL_ISIN=INE121A07QY9` (user-supplied; real responses to be verified during integration) and downstream processor admission/read access. BSE starts with the current IST date and uses at least three earlier-weekday availability fallbacks as defined above; a manually supplied published date is not required.
- Initial volume: approximately 10,000 NSDL events/day (60,000 source calls/day before retries and smoke tests), plus one BSE event per scheduled weekday. Source sizes, burst distribution, and upstream request limits still need validation to tune concurrency, timeouts, and file limits. Load tests must measure aggregate source request rate, queue age, S3 request cost, and reconciler scan delay at this volume; per-run concurrency alone does not cap aggregate calls across Lambda invocations.
- Initial job configuration is specified above for BSE debt bhavcopy and all six NSDL API calls; the processor selects its YAML contract using the manifest `dataschema` URN. `event_type`, `job_id`, and `format` are validated source metadata and support routing and traceability. BSE runs at 20:00 Asia/Kolkata, Monday through Friday; NSDL is externally SQS-triggered and has no recurring schedule.
- Source/rule mappings for any existing CloudWatch Events/EventBridge producers; the CloudEvents envelope and Scheduler mapping in section 6 are agreed.

## 18. AWS references

- [S3 strong consistency](https://aws.amazon.com/s3/consistency/): reads and listings after completed writes.
- [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html): object creation and ETag-based update preconditions.
- [Lambda ephemeral storage](https://docs.aws.amazon.com/lambda/latest/dg/configuration-ephemeral-storage.html): configurable temporary storage.
- [Lambda quotas](https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html): standard execution limits.
- [Lambda with SQS configuration](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html): visibility timeout and event source setup.
- [EventBridge schedule types](https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html): cron expressions and timezones.
- [Go on Lambda](https://docs.aws.amazon.com/lambda/latest/dg/lambda-golang.html): runtime and packaging.

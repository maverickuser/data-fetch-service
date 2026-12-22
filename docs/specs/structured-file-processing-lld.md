# Structured File Processing — Low-Level Design

Status: design closed for implementation planning. All open questions were resolved on 2026-10-02.
Updated: 2026-12-22 (section 24, bond yield, approved at G2 on 2026-12-21, decisions 0020 and 0021; section 25 and the bond page fields, approved at G2 on 2026-12-22, decisions 0022 to 0026; section 26, price basis and BSE reported trades, approved at G2 on 2026-12-22, decisions 0027 to 0029, which also change sections 2.1, 5.1, 17, 20.3, 20.12, 22.1, 23.5, 23.8, 24 and 25.2).
Source specification: [structured-file-processing-spec.md](structured-file-processing-spec.md).

This document records the CSV and JSON processing rules. Both formats are submitted through an S3 manifest, as confirmed against the fetch-service LLD and implementation plan. Sections 2–11 describe CSV unless explicitly stated otherwise; section 13 defines JSON-specific behavior. Section 15 records internal field names; section 17 records agreed schemas and business-table names. The submission API is defined in the OpenAPI 3.1 contract. Read endpoints are public and unauthenticated; POST requires AWS IAM authorization at API Gateway (section 23). Read APIs are in section 20 and [data-processing-service-read-openapi.yaml](data-processing-service-read-openapi.yaml); operational defaults, retention, and sizing in section 21; table definitions in section 22. Section 23 defines the serverless runtime: Lambda functions, API Gateway, the FIFO queue, and the outbox sends. Every section describes the current design; a contradiction between sections is a defect to fix in the same PR that finds it, not a rule to resolve by section order. The standalone YAML contract files in [`contracts/`](../../contracts) are authoritative over the illustrative snippets in section 6.

## 1. Scope and agreed technology

- Java with Spring Boot, running on AWS Lambda behind Amazon API Gateway (agreed 2026-10-02). Section 23 describes the runtime architecture.
- The worker is an SQS-triggered Lambda function, without Spring Batch. Application processing records govern execution, attempts, recovery, and the agreed transaction boundaries; do not add Spring Batch metadata tables or its job repository.
- Amazon SQS for asynchronous processing.
- The outbound security-details SQS queue is externally provisioned. Its ARN and queue URL are supplied to this service; this project's Terraform does not create, import/manage, or destroy that queue. Internal file-processing queue ownership is a separate concern.
- PostgreSQL on Amazon RDS for jobs, rejected records, validation issues, outbox events, and accepted securities data. Complete canonical run output is stored in the service's own S3 bucket (section 17.5).
- One database with two agreed schemas: `securities_data` for accepted securities-domain data and `data_processing` for jobs, rejected records, validation issues, and delivery bookkeeping. See section 17 for table names and section 22 for definitions.
- Repository: `https://github.com/maverickuser/data-processing-service`. GitHub Actions provides CI and CD; Terraform manages service-owned infrastructure. Service documents, contracts, and code live in that repository; the implementation plan is [docs/plans/data-processing-service-implementation-plan.md](../plans/completed/data-processing-service-implementation-plan.md). Adapt the fetch-service engineering guidance to Java/Spring Boot rather than adopting its Go/Lambda architecture or language-specific commands.
- AWS deployment region is `ap-south-1`, supplied by the GitHub Actions configuration variable `aws_region` (`${{ vars.aws_region }}`). Pass it to Terraform as `TF_VAR_aws_region` and to AWS authentication/SDK configuration consistently; do not hardcode the region in application logic.
- Deploy one environment, `prod`, initially. Do not provision separate development or staging environments. Persistent and disposable Terraform roots/states both belong to this production environment; lifecycle separation does not imply multiple deployment environments.
- Lambda functions and RDS run in private subnets of the shared VPC. Public read-only APIs and the submission route are served by one API Gateway HTTP API. Read routes are public and unauthenticated. `POST /v1/event-ingestions` requires AWS IAM authorization (SigV4) and only the fetch service's delivery role is permitted to invoke it; there are no load balancers. Authentication for the public read surface may be added later. AWS IAM roles govern service access to S3, SQS, and other AWS resources. See section 23.
- Shared-VPC enforcement: the separate repository `cloud-platform-network` (https://github.com/maverickuser/cloud-platform-network) is the sole owner of the VPC, subnets, route tables, optional NAT gateway, VPC endpoints, and the per-service Lambda security groups, in its own Terraform state. This service calls its reusable workflow before deployment and reads its outputs. Data-fetch-service runs its Lambdas outside the VPC because it calls public sources. Neither application stack creates a second VPC.
- Agreed API hostname: `processing.kagent.app`. The existing public Route 53 hosted zone for `kagent.app` is shared with another application. Reference that existing zone (prefer an explicitly supplied hosted-zone ID); do not create or assume Terraform ownership of the zone. The hostname is an API Gateway custom domain. Manage only this service's subdomain alias and its own certificate-validation records. Preserve apex records and all other applications' records during deployment and teardown. Application authentication is disabled initially; detailed public/private DNS records remain to be finalized; the shared-VPC and private-submission network contract is fixed above.
- Application teardown must preserve PostgreSQL, including accepted securities data, processing jobs, rejected records, and outbox records; the canonical-file S3 bucket is preserved the same way. Manage the database and the supporting resources it depends on through a separate persistent Terraform root/state and lifecycle, outside the disposable application's destroy workflow.
- Versioned YAML source-validation and mapping contracts in Git. Java implements a fixed set of referenced rules; YAML contains no executable code or expressions.
- Initially approximately 10 CSV files per day, each no larger than 10 MB. A JSON manifest request has a combined 10 MB limit across its listed JSON files. Agreed: 10 MB means 10,485,760 bytes (10 × 1024 × 1024) of S3 object size, for one CSV or for the listed JSON files combined; the manifest object itself is limited to 1,048,576 bytes. Exceeding a limit makes the job `FAILED` with `SOURCE_TOO_LARGE` and no business-data changes.
- Processing runs in parallel across ordering groups and strictly one at a time within a group (one trade date, or one ISIN), with worker concurrency capped at 10 (section 23). The upstream service plans for bursts of roughly 10,000 NSDL requests per day initially.

An upstream service downloads, verifies, and uploads each original file to S3. It calls this service only after the object is complete and ready. Successfully uploaded source objects are not subsequently overwritten. The upstream service runs in the same AWS account.

This service does not upload or replace original files. A submission references a completed S3 manifest: BSE lists one extracted CSV; NSDL lists the complete downloaded JSON set for one ISIN. Process exactly the listed files, even when they occupy different subfolders. Do not discover processing inputs by scanning a prefix. This supersedes the earlier direct CSV-object and JSON-prefix submission designs.

## 2. Input and output

### 2.1 Submission

The submission follows section 11 of [the fetch-service LLD](https://github.com/maverickuser/data-fetch-service/blob/main/docs/specs/data-puller-service-lld.md#11-manifest-fingerprint-and-processor-contract), corroborated by PRs 06–07 of [its implementation plan](https://github.com/maverickuser/data-fetch-service/blob/main/docs/plans/data-fetch-service-implementation-plan.md). It includes an `Idempotency-Key` header and the S3 location of the complete event manifest. External fetch-service field names retain their defined snake_case spelling.

The object at `data.manifest.bucket`/`data.manifest.key` is a CloudEvents 1.0 event. The CloudEvent `type` identifies the manifest envelope (`com.bondplatform.dataset.manifest.v1`). The CloudEvent `dataschema` is the stable dataset contract URN used by the processor: `urn:bond-platform:dataset:nsdl-security`, `urn:bond-platform:dataset:bse-debt-trades` or, since decision 0027, `urn:bond-platform:dataset:bse-icdm-trades` (BSE's reported trades, a CSV handled like the bhavcopy, section 26.1). These v1 URNs are immutable; an incompatible contract revision gets a new URN rather than changing the meaning of an existing one. The processor rejects an unknown dataset URN or a mismatch between `dataschema` and the manifest's `data.event_type`/file set.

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

The formal upstream request/response/error contract is [data-processing-service-openapi.yaml](data-processing-service-openapi.yaml), also available as [JSON](data-processing-service-openapi.json) (OpenAPI 3.1). Both serializations must remain equivalent. HTTP carries the complete CloudEvent with `data.manifest`; the immutable S3 manifest retains the previously agreed CloudEvent with `data.files`. Distinguish their IDs: `urn:bond-platform:submission:{run_id}` for HTTP and `urn:bond-platform:manifest:{run_id}` for the S3 event. A `(source, id)` pair must never identify two different payloads. Retain the same HTTP event, including `time`, across retries. The HTTP reference is `data.manifest.bucket/key`, optionally pinned by `version_id`; it is never a prefix. Dataset URN, source, type, subject, schema version, fetch event ID/type, run ID, inputs, and fingerprint must agree between submission and stored manifest. `job_id` never determines which JSON fields are extracted: the one dataset contract applies all configured paths present in every file.

Admission validates the HTTP envelope and idempotency, then atomically persists the job, immutable admission receipt, pinned processing contracts, and dispatch intent before returning `202`. S3 reads and manifest/file checks run asynchronously. Failures discovered there appear in job status/errors, not as a later HTTP rejection. HTTP request limit is 65536 UTF-8 bytes, separate from source-data limits. Responses use processor camelCase; upstream event data retains snake_case. Replays return the same receipt with admission status `ACCEPTED`, even after processing ends; the status URL provides current state. `Location` and `statusUrl` point to the public read-only job resource. HTTP errors use RFC 9457 `application/problem+json`; see the OpenAPI document for 400/409/413/415/429/500/503 responses and retry rules. Read APIs carry no authentication. POST requires AWS IAM authorization (SigV4) at API Gateway, permitted only to the fetch service's delivery role (section 23). Read APIs remain public and unauthenticated.


- A durably accepted new job returns `202 Accepted` and a job ID.
- The fetch service considers the handoff complete after durable HTTP 202 admission. It does not poll or await a processing-completion callback. Status/error APIs remain available for users and other consumers.
- The same idempotency key with the same semantic payload returns the existing job with HTTP 202, including terminal jobs; it does not create a new processing attempt. Do not return 200 on admission replay because the fetch service accepts only 202.
- Reusing a key with a different payload returns `409 Conflict`.
- An intentional corrected submission uses a new key and creates a new job.
- CSV manifests require `inputs.exchangeName` and `inputs.tradeDate`. Apply these values to every trade in the listed file and cross-check them against the filename. They are manifest metadata, not additional selected CSV columns.
- Filename `BSE_fgroup01012026.csv` carries `2026-01-01` in `DDMMYYYY` format. Its date must match `tradeDate`; mismatch rejects the job.
- The manifest supplies the authoritative `tradeDate` in ISO `YYYY-MM-DD` format, derived by the fetch service from its already resolved logical run date. For example, `inputs: {"exchangeName": "BSE", "tradeDate": "2026-01-01"}` must agree with `BSE_fgroup01012026.csv`. Do not infer either required manifest value solely from the filename or current worker time. A mismatch rejects processing without business-data changes; precise exchange normalization remains part of contract validation.
- Agreed: the CSV basename must match `{exchangeName}_...{DDMMYYYY}.csv` — the exchange is the text before the first underscore and the date is the eight digits immediately before `.csv`. A filename with no exchange prefix, no eight-digit date, or an impossible calendar date makes the job `FAILED` with `INVALID_SOURCE_FILENAME` and no business-data changes.

Submission request, response and error schemas are defined in the linked OpenAPI document; read API schemas are in section 20. The agreed access split is: read-only endpoints are public and unauthenticated initially; processing submission requires AWS IAM authorization and is granted only to the fetch service (section 23). The public surface must not accept S3 locations, idempotency-key submissions, or any operation that changes business data.

### 2.2 Selected columns and mapping

All twelve selected headers must exist (`FACE VALUE` was added on 2026-10-02, `COUP0N (%)` on 2026-10-12, decision 0004, and `sc_name` with decision 0023). Only ISIN must contain a nonblank value in every row.

| Source | Internal field | Java value | PostgreSQL value | Required value |
|---|---|---|---|---|
| Manifest `inputs.tradeDate` | `tradeDate` | `LocalDate` | `DATE` | Yes |
| Manifest `inputs.exchangeName` | `exchangeName` | `String` | Text | Yes |
| `Security_cd` | `securityCode` | `String` | Text | No |
| `Open Price` | `openPrice` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `High Price` | `highPrice` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `Low Price` | `lowPrice` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `Close Price` | `closePrice` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `Total Traded Volume` | `tradedVolume` | `BigInteger` | Integer-valued `NUMERIC` | No |
| `Number of Trades` | `numberOfTrades` | `BigInteger` | Integer-valued `NUMERIC` | No |
| `Total Turnover` | `turnover` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `FACE VALUE` | `faceValue` | `BigDecimal` | `NUMERIC` without declared scale | No |
| `sc_name` (decision 0023) | `securityShortName` | `String`, trimmed | Text | No |
| `ISIN No.` | `isin` | `String` | Text | Yes |
| `COUP0N (%)` | the security's `couponRate` | `Percent` | `NUMERIC` with unit `PERCENT` on `securities` | No |

`COUP0N (%)` (spelled with a zero, as BSE writes it) is the only bhavcopy column that fills the security rather than the summary. The mapping contract names it under `securityFields`. Zero, like a blank, means no update; an invalid value drops only the rate (section 5.2). Which rate the security keeps is decided in section 15.3.

`BigInteger` is proposed to avoid inventing a business range limit for counts. Database numeric types still have finite technical limits; an unrepresentable value must fail explicitly, never round or truncate silently.

`sc_name` is BSE's short code for the bond, 12 characters padded with spaces (such as `1003EFSL35`); it is trimmed, and a blank is no value. The unselected column `Maturity Date` (filled in 96 of the 18,935 rows of 13 Oct to 18 Dec 2026) and any future additional columns are ignored for field validation and mapping. They remain in the unchanged original file in S3. Canonical field data contains only the twelve selected columns. The real header, in file order, is `Security_cd,sc_name,Open Price,High Price,Low Price,Close Price,Total Traded Volume,Number of Trades ,Total Turnover,ISIN No.,FACE VALUE,COUP0N (%),Maturity Date`; the test fixture `BSE_fgroup01012026.csv` uses it (decision 0023).

## 3. Processing flow

```text
Receive manifest reference, event metadata, and idempotency key
  -> Validate admission envelope
  -> Durably accept job and arrange queue delivery
  -> Return HTTP 202 and job ID
  -> Load and persist required manifest exchangeName and tradeDate
  -> Cross-check the selected CSV filename exchange and date
  -> Process jobs in submission order for each trading date
  -> Read source object and enforce size limit
  -> Parse the entire CSV structure and validate headers
  -> Create canonical records for selected fields
  -> Normalize, parse, and collect all applicable validation errors
  -> Select the last valid row for each normalized ISIN
  -> Preserve quarantine outcomes and canonical lineage
  -> Upsert all accepted trades in one database transaction
  -> Publish terminal status and counts
```

No trade is updated until the full file has been checked. A malformed row late in the file must not leave earlier trade updates committed.

Files for the same trading date run one at a time in submission order, including retries. A job that exhausts its attempts becomes `FAILED` and releases later jobs for that date.

## 4. Canonical model

### 4.1 Logical entities

These are conceptual entities; tables are in sections 17 and 22. Canonical rows are written to the run's S3 canonical file, and only rejected rows are also stored in PostgreSQL (section 17.5).

| Entity | Responsibility |
|---|---|
| Job | Request identity, trade date, source reference, pinned contract versions, status, counters, ordering, and timestamps |
| Processing attempt | Attempt number, execution status, transient failure details, and timestamps |
| Canonical row | Selected source fields, record location, normalization/parsing results, validation errors, and final disposition |
| Current trade | Latest accepted values for `(isin, tradeDate, exchangeName)` and a reference to the supplying canonical row |

Committed canonical history is retained across processing attempts and intentional resubmissions. A later submission does not rewrite previous canonical evidence. An attempt's records are finalized before publication and are not reused as mutable source records by later attempts.

### 4.2 Canonical row example

For readability this example shows one of the twelve selected fields. A complete canonical row contains all twelve, including blank optional fields.

```json
{
  "canonicalRowId": "row-123",
  "jobId": "job-123",
  "attemptNumber": 1,
  "tradeDate": "2026-01-01",
  "source": {
    "bucket": "source-bucket",
    "key": "DEBTBHAVCOPY01012026/BSE_fgroup01012026.csv",
    "recordNumber": 2
  },
  "sourceContractVersion": "fgroup-csv-v1",
  "mappingContractVersion": "fgroup-trade-v1",
  "fields": {
    "close_price": {
      "sourceHeader": "Close Price",
      "columnIndex": 6,
      "rawValue": " 1,234.5600 ",
      "normalizedValue": "1234.5600",
      "parsedValue": "1234.5600",
      "dataType": "DECIMAL",
      "validationStatus": "PASSED",
      "errors": []
    }
  },
  "rowValidationStatus": "PASSED",
  "disposition": "ACCEPTED",
  "rowErrors": []
}
```

Record numbers are one-based logical CSV record numbers, including the header as record 1. Column indexes are one-based and follow the actual file order. A CSV record can span physical lines; physical start/end line information may also be recorded if the parser supplies it.

Stored lines (implemented in PR 26a) carry no separate `canonicalRowId`: a line is identified by `jobId`, `attemptNumber`, the source key, and `recordNumber`, the origin reference of section 7. Every line also has `supersededBy`, the winning record number for a superseded row and `null` otherwise.

`rawValue` is the decoded cell string before normalization, not an exact slice of CSV syntax: quoting and escaping are handled by the CSV parser. Exact source bytes remain in S3.

Proposed durable canonical representation: decimal and integer parsed values are stored as strings with an explicit `dataType`, avoiding precision loss through generic JSON handling. Java reconstructs exact typed values from them. This is separate from API serialization: decimal API values are JSON numbers, as agreed. No server-side floating-point conversion or rounding is allowed.

| Case | Parsed value | Field status | Error |
|---|---|---|---|
| Valid populated field | Typed value, serialized according to canonical convention | `PASSED` | None |
| Blank optional field | `null` | `PASSED` | None |
| Blank ISIN | `null` | `FAILED` | `REQUIRED_VALUE_MISSING` |
| Unparseable numeric value | `null` | `FAILED` | Parsing error |
| Parsable but negative number | Preserve parsed number | `FAILED` | `NEGATIVE_VALUE` |

An invalid field's raw value is always retained. A negative value is parsable, so retaining its typed value distinguishes parsing failure from constraint failure.

### 4.3 Row dispositions

- `ACCEPTED`: row passes validation and is the last valid occurrence of its normalized ISIN.
- `QUARANTINED_INVALID`: at least one applicable field or row-level rule fails.
- `QUARANTINED_SUPERSEDED`: row passes validation, but a later valid row has the same normalized ISIN.

A structurally rejected file has no accepted rows. Partial diagnostic records, if persisted before structural failure is detected, must not be presented as completed canonical output eligible for mapping.

## 5. Validation and normalization

### 5.1 File-level rules

- Enforce the configured maximum source size.
- Reject an empty file or a header-only file.
- Reject malformed CSV, including broken quoting or a data record whose cell count differs from the full header count, including unselected columns.
- Trim surrounding header whitespace and compare headers case-insensitively using locale-independent normalization.
- Reject duplicate headers after normalization, including duplicate unselected headers.
- Require all twelve selected headers (section 2.2); permit reordering and additional headers.
- Ignore additional columns for value validation, while still checking overall CSV structure.
- Reject a filename/trading-date mismatch.

Agreed parser settings: CSV and JSON are UTF-8; a leading UTF-8 byte-order mark is accepted and ignored. CSV follows RFC 4180 (comma delimiter, double-quote quoting, doubled quote as escape, CRLF or LF record ends). Fully blank physical lines, including lines of only whitespace, are skipped; they are not records, are not counted, and are not errors. A source contract may name one footer rule (`file.footer`, from a fixed set; an unknown name fails startup). The only one is `bseNote` (decision 0027, section 26.3): after the last data record, every record of exactly one cell whose text, trimmed, starts with `NOTE:-` is a footer record, skipped and counted apart (logged, never an error and never in `sourceRecords`); such a record followed by a data record is not a footer and fails the file as `MALFORMED_CSV` by its cell count. BSE's `icdm` file ends with blank lines and `NOTE:-"Trading price indicates price in per 100 basis"`. A contract without `file.footer` (the bhavcopy) reads files exactly as before. A stray double quote inside an unquoted cell is kept as part of the cell text and fails only that field's validation, not the whole file. Bytes that are not valid UTF-8 make a CSV `MALFORMED_CSV` and a JSON file malformed (skipped with an error). Embedded grouping commas must be correctly quoted by the source CSV.

### 5.2 Field-level rules

Normalization never mutates the stored raw string.

1. Trim surrounding field whitespace.
2. Convert empty optional fields to `null`; whitespace-only ISIN fails required validation.
3. Normalize ISIN to uppercase. Perform no ISIN length, format, or check-digit validation in v1.
4. Preserve security code as text, including leading zeros.
5. For populated numeric fields, accept ungrouped numbers or valid Western/Indian comma grouping, with `.` as decimal separator.
6. Validate grouping before removing commas. Do not blindly strip malformed separators.
7. Parse exactly; never use `float` or `double` as an intermediate.
8. Reject negative prices, volume, number of trades, and turnover; allow zero.
9. Require mathematical whole numbers for traded volume and number of trades. For example, `14.00` becomes integer `14`; `14.50` fails.
10. Do not impose a fixed fractional scale on prices or turnover; do not round their values.
11. Treat a coupon of zero (`0`, `0.00`) as no value: the bhavcopy writes zero where it reports no coupon (`zeroToNull`, decision 0004).
12. An invalid coupon (text, a negative number, malformed grouping, or more digits than a percent holds) does not quarantine the row. The contract marks the field `onInvalid: ignoreValue`: the field is `IGNORED`, has no value, and keeps its error. The row stays `ACCEPTED` and its summary is published. The error is stored and counted (section 17.5), so the job ends `COMPLETED_WITH_ERRORS` even when every row was accepted. Only an optional field outside the row rules may ignore invalid values.

Examples of accepted grouped numeric text: `1,234.56`, `1,23,456.78`. Decimal-comma interpretation is not enabled. Scientific notation, currency symbols, parentheses for negatives, and other formats have not been agreed; the proposed v1 grammar excludes them.

### 5.3 Cross-field price checks

Run each comparison only when both participating fields are populated and individually valid:

- `highPrice >= lowPrice`
- `openPrice >= lowPrice`
- `openPrice <= highPrice`
- `closePrice >= lowPrice`
- `closePrice <= highPrice`

Collect every applicable error rather than stopping at the first. Do not emit dependent comparison errors when an input cannot be parsed or has already failed its own constraints.

### 5.4 Duplicate selection

Duplicate identity is the normalized ISIN within this file. All rows receive their own validation results before winner selection.

- Select the last individually valid row in file order for each ISIN.
- Earlier valid rows for that ISIN become `QUARANTINED_SUPERSEDED` with `DUPLICATE_ISIN_SUPERSEDED` and a reference to the winning record number.
- Invalid occurrences retain their validation errors and never displace a valid occurrence.
- If no occurrence is valid, no trade is produced for that ISIN.

Example: row 2 valid, row 5 valid, row 9 invalid for the same ISIN results in row 5 accepted, row 2 superseded, and row 9 invalid.

## 6. Proposed YAML contracts

The YAML below is the original illustration and is superseded by the contract files in `contracts/` (2026-10-02). Those files hold only the keys the service reads: fields, types, named rules, row rules, the duplicate key, size limits, JSON paths, and mappings. Behaviour that is the same for every dataset (CSV dialect and header matching, number format, row-rule execution, duplicate winner selection, presence handling, persistence semantics) is fixed in code and specified in sections 5, 7, and 13 rather than repeated as configuration, and a contract containing any other key fails startup. Field types are named `text`, `decimal`, `integer`, `date`, and `percent`.

These examples define a small application-specific declarative format. Java must validate the configuration and reject unknown rules, conflicting mappings, or invalid rule parameters at startup.

### 6.1 Source contract

```yaml
id: fgroup-csv
version: v1
format: csv

headers:
  normalize: [trim, caseInsensitive]
  duplicates: rejectFile
  additionalColumns: ignore
  selectedHeadersRequired: true

fields:
  security_code:
    header: Security_cd
    type: string
    requiredValue: false
    normalize: [trim, blankToNull]
  open_price:
    header: Open Price
    type: decimal
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  high_price:
    header: High Price
    type: decimal
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  low_price:
    header: Low Price
    type: decimal
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  close_price:
    header: Close Price
    type: decimal
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  traded_volume:
    header: Total Traded Volume
    type: integer
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  number_of_trades:
    header: Number of Trades
    type: integer
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  turnover:
    header: Total Turnover
    type: decimal
    requiredValue: false
    normalize: [trim, blankToNull, normalizeGroupedNumber]
    validate: [nonNegative]
  isin:
    header: ISIN No.
    type: string
    requiredValue: true
    normalize: [trim, blankToNull, uppercase]

numericFormat:
  decimalSeparator: '.'
  groupingSeparator: ','
  acceptedGrouping: [western, indian]
  validateGroupingBeforeRemoval: true
  rounding: forbidden
  integerParsing: exactMathematicalInteger

rowRules:
  - rule: greaterThanOrEqual
    left: high_price
    right: low_price
  - rule: greaterThanOrEqual
    left: open_price
    right: low_price
  - rule: lessThanOrEqual
    left: open_price
    right: high_price
  - rule: greaterThanOrEqual
    left: close_price
    right: low_price
  - rule: lessThanOrEqual
    left: close_price
    right: high_price

rowRuleExecution:
  requirePresentAndValidOperands: true
  collectAllErrors: true

duplicates:
  key: isin
  winner: lastValidRow
  otherValidRows: quarantineSuperseded
```

Required-value checks run after trim/blank normalization and before optional-null short-circuiting. Nonblank inputs must be parsed successfully before their typed constraints run. Integer parsing must use an exact conversion, not truncation.

### 6.2 Mapping contract

```yaml
id: fgroup-trade
version: v1
sourceContract: fgroup-csv-v1
target: Trade
eligibleDisposition: ACCEPTED

contextMappings:
  tradeDate: tradeDate
  exchangeName: exchangeName

fieldMappings:
  security_code: securityCode
  open_price: openPrice
  high_price: highPrice
  low_price: lowPrice
  close_price: closePrice
  traded_volume: tradedVolume
  number_of_trades: numberOfTrades
  turnover: turnover
  isin: isin

persistence:
  key: [isin, tradeDate, exchangeName]
  action: upsert
  onMatch: replaceAllMappedValues
  optionalNulls: overwriteExistingValues
  missingIsins: leaveExistingTradesUnchanged

lineage:
  canonicalRowReference: required
```

The mapper consumes validated typed canonical fields, not raw CSV strings, and does not perform additional hidden normalization. Contract IDs and versions are pinned when the job is accepted and must remain available across retries and deployments. Store a contract content hash as an implementation safeguard against changing an existing version in place.

## 7. Internal trade semantics

Example internal object:

```json
{
  "tradeDate": "2026-01-01",
  "exchangeName": "BSE",
  "securityCode": "976009",
  "openPrice": 114200.00,
  "highPrice": 114200.00,
  "lowPrice": 114200.00,
  "closePrice": 114200.00,
  "tradedVolume": 14,
  "numberOfTrades": 1,
  "turnover": 1598800.00,
  "isin": "INE0KH208019",
  "canonicalRowId": "row-123"
}
```

- A database uniqueness constraint enforces `(isin, tradeDate, exchangeName)`.
- A new valid record inserts or replaces all mapped values for that key.
- Optional nulls overwrite previous values; this is not a patch/merge operation.
- Invalid or superseded records never change the current trade.
- ISINs absent from the new submission remain unchanged.
- Repeating the same values leaves the business state equivalent, although an intentional new submission has distinct history and may update lineage.
- The origin reference (job ID, source filename, record number — `canonicalRowId` in the examples above denotes this reference) plus the pinned mapping contract resolves field-level lineage without copying every raw value into the trade object. `tradeDate` and `exchangeName` trace to manifest inputs, cross-checked against the filename.

## 8. Atomic publication, retry, and ordering

### 8.1 Transaction boundary

Rejected-record evidence may be persisted in bounded batches, and the canonical file written to S3, before trade publication. It is associated with an attempt and is not treated as published trade data.

After complete structural validation, row validation, and duplicate selection:

1. Build the accepted set from finalized canonical outcomes.
2. If the set is empty, finalize the job as `FAILED`; leave trades unchanged.
3. Otherwise begin one database transaction for the whole accepted set.
4. Ensure each accepted ISIN has a security record, creating an ISIN-only record when absent.
5. Upsert accepted trades and their canonical references, then write the yield record of each accepted BSE summary (section 24.7, decision 0020).
6. Only for securities newly inserted by this accepted-trade transaction, durably record a security-details event in the same transaction, as described in section 14. Existing securities never trigger a new event through trade processing, even if they contain only ISIN.
7. Record the successful publication and final job status/counts in that same transaction.
8. Commit, then acknowledge the queue message. The same invocation then sends the committed security-details events to SQS, unless an older event in the same ordering group is still pending; the daily sweeper delivers anything left (section 23.4).

A transaction failure rolls back all trade updates for the file. Quarantine evidence already persisted remains available. A queue redelivery after a committed publication checks the durable terminal state and does not publish again.

### 8.2 Reliable delivery through the outbox

SQS and PostgreSQL do not share a database transaction. Admission persists the job and an outbox entry in one transaction. After commit, the same invocation sends the entry to SQS; if that send fails, or an older entry in the same ordering group is still pending, the daily sweeper delivers it (section 23.4). This avoids accepting a job in PostgreSQL but silently losing it before enqueueing.

The processing queue is SQS FIFO. The message group is the job's ordering group: `trade-date:{date}` for CSV and `isin:{isin}` for JSON (section 23.3). A durable acceptance sequence within each ordering group (`ingestion_requests.acceptance_sequence`) and in-order outbox sends define order; HTTP requests that arrive concurrently are ordered by that sequence. FIFO deduplication uses the outbox event ID. Queue deduplication alone does not replace API idempotency or durable job-state checks.

Ordering holds through retries, and a delayed older job never overwrites a newer committed submission.

### 8.3 Retry policy

- Three total processing attempts for temporary failures, such as transient S3/database unavailability.
- Validation/content failures do not trigger automatic retries.
- Quarantined rows do not trigger a retry of an otherwise completed job.
- Retrying a transient failure retains the same job and pinned contracts, with a new attempt identity when processing actually restarts.
- After attempts are exhausted, mark the job `FAILED` and let the next job for the same date proceed.
- A corrected intentional submission uses a new idempotency key and enters the queue as a new job.
- Retry delay, visibility timeout, and dead-letter handling are agreed in sections 21 and 23.

## 9. Job status and review

Nonterminal statuses are `QUEUED`, `PROCESSING`, and `RETRY_PENDING` (section 20.3).

Agreed terminal outcomes:

| Outcome | Status |
|---|---|
| At least one accepted row, no quarantined rows | `COMPLETED` |
| At least one accepted row, at least one quarantined row | `COMPLETED_WITH_ERRORS` |
| No accepted rows, invalid file, or exhausted processing retries | `FAILED` |

Quarantine counts include superseded duplicate rows. Counts describe the final applicable attempt, not a sum across retries. For a structurally valid, completely evaluated file, accepted plus quarantined rows equals source data records. Malformed files may have incomplete counts and must report that clearly.

Review APIs will expose job/attempt identity, trade date, source record number, raw selected values, and field/row errors. Quarantine data is held in PostgreSQL; S3 export or archival is not required initially. Review endpoints are read-only; they do not directly correct data or resubmit jobs. A corrected input follows the internal submission API with a new idempotency key. Canonical history itself is not edited in place.

Illustrative validation error:

```json
{
  "code": "INVALID_DECIMAL",
  "field": "close_price",
  "sourceHeader": "Close Price",
  "recordNumber": 7,
  "rawValue": "abc",
  "message": "Expected a decimal with a dot decimal separator and optional valid comma grouping."
}
```

Proposed stable error codes include `REQUIRED_HEADER_MISSING`, `DUPLICATE_HEADER`, `MALFORMED_CSV`, `EMPTY_FILE`, `TRADE_DATE_MISMATCH`, `REQUIRED_VALUE_MISSING`, `INVALID_NUMBER_GROUPING`, `INVALID_DECIMAL`, `NOT_WHOLE_NUMBER`, `NEGATIVE_VALUE`, `PRICE_INCONSISTENT`, and `DUPLICATE_ISIN_SUPERSEDED`. JSON field validation adds `INVALID_DATE` (not a real date from 1900 onwards in an accepted format) and `INVALID_TYPE` (a JSON value of the wrong kind, such as a number where text is due). Numbers longer than 1,000 characters are `INVALID_DECIMAL`.

## 10. Component responsibilities

| Java component | Responsibility |
|---|---|
| Submission service | Validate request, enforce idempotency, pin contracts, persist job/outbox |
| Contract registry | Load and validate versioned YAML; resolve fixed Java rules |
| Outbox dispatcher | Send committed outbox events in ordering-group order, from the committing invocation and from the daily sweeper (section 23.4) |
| Processing worker | Claim job, track attempts, orchestrate stages, acknowledge after durable outcome (the worker Lambda, section 23.1) |
| S3 source reader | Read unchanged source with bounded size and source metadata |
| CSV canonicalizer | Parse structure, resolve headers, preserve selected raw cells and locations |
| Field normalizer/parser | Apply declared normalization and exact typed parsing |
| Validation engine | Required/type/constraint checks and conditional cross-field checks |
| Duplicate resolver | Choose last valid row per normalized ISIN |
| Trade mapper | Produce internal trades from accepted typed canonical rows |
| Trade publisher | Atomically upsert the accepted set and finalize publication |
| Review/status service | Read statuses, counts, and errors for the read APIs (section 20) |
| Screener service | Filter, sort, page, group, and count the screener rows for the bond screener, in memory, from a per-environment copy (sections 20.6–20.11) |

Do not retain an entire file as a large object graph merely because the input limit is 10 MB; canonical objects can be much larger than source bytes. Stream parsing and persist bounded batches. Duplicate selection keeps, per normalized ISIN, only the last valid record seen while streaming; it does not depend on persisted rows. The atomic trade transaction can execute bounded write batches while remaining a single transaction.

## 11. Required verification scenarios

- Header normalization, reordering, missing selected headers, duplicate normalized headers, and additional columns.
- Optional blanks versus required ISIN; leading zeros in security code; uppercase/trimmed ISIN identity.
- Western and Indian grouped numeric values; malformed grouping; exact high-precision decimals without rounding.
- Fractional volume/count rejection, integer-valued decimal acceptance, negative rejection, and zero acceptance.
- Price comparisons with complete, partial, and invalid operands; collection of all applicable errors.
- Last-valid duplicate wins, including a later invalid occurrence.
- Partial success and all-quarantined outcomes, including correct duplicate quarantine counts.
- Entire-file rejection for a malformed late record, with no trade changes.
- Upsert of existing keys, null overwrites, absent ISIN preservation, and traceable canonical history.
- Transaction rollback on a mid-publication failure; queue redelivery after a successful commit.
- Idempotency replay versus conflicting payload, corrected submissions, and per-date ordering through retries.

## 12. Deferred decisions

All design decisions needed for implementation were closed on 2026-10-02. Deliberately out of v1 scope:

- Authentication for the public read APIs.
- Mapping of the NSDL redemptions file's partial-redemption list `redemption[]` (the file's redemption type and call and put options are read since decision 0022).
- Per-submission collection-membership tracking (which collateral assets or listings appear in the latest source).
- Downloadable error reports, review-correction workflow, and S3 export of rejected records.
- Manual refresh or re-fetch of security details for an existing ISIN through this service. Processing stored files again is the reprocess command of section 25 (decision 0026); fetching again is the fetch service's manual run.
- Multi-AZ database, a NAT gateway (none by default, section 21.2), and additional environments.

Java/Spring versions and the CSV parser library are implementation-plan choices.

## 13. JSON manifest processing

This section records agreed JSON behavior. Do not apply CSV row quarantine, trade-date identity, or null-overwrite behavior to JSON: JSON uses field-level quarantine, filename ISIN identity, and no-update semantics for nulls/placeholders.

### 13.1 Submission and source identity

- One request identifies an S3 manifest listing multiple JSON files for exactly one ISIN.
- Process the exact `files[]` entries. Files can be located under different subfolders, as in the fetch-service `runs/{run_id}/raw/{job_id}/{attempt}/` layout. Neither a shared parent folder nor a filename suffix determines inclusion. The earlier single-flat-prefix discovery requirement is superseded.
- No snapshot date is required in the request or filename. A date segment in the prefix is organizational metadata, not an effective business date or CSV trading date. Requests continue to apply in submission order; an older snapshot submitted later is not automatically rejected based on its date.
- The upstream service submits only after all files are completely uploaded. No files are added or changed afterward, including during retries.
- Extract ISIN from each filename before its first underscore, or before `.json` when no underscore exists. Use the basename, not directory names. Both `INE831R08076_ratings.json` and `INE831R08076.json` are accepted naming forms.
- Trim the extracted filename ISIN and uppercase it. A nonblank filename identifier is mandatory; no ISIN format or check-digit validation applies. The remaining filename is unrestricted and does not select field mappings.
- All filenames must identify the same ISIN. A mismatch makes the entire request invalid: record/log the error, mark it failed, and publish no business-data changes. Job/error bookkeeping can still be persisted.
- The filename-derived ISIN is authoritative. An ISIN inside a payload is optional; disagreement is logged as a warning and does not block processing or redirect data to another security.
- The combined size of JSON files must not exceed 10 MB.
- An empty manifest file list, or a JSON request listing no JSON files, fails without business-data changes.
- Select the processor-owned YAML contract from the CloudEvent `dataschema` URN. In v1, `urn:bond-platform:dataset:nsdl-security` maps to the single `nsdl-security-json-v1.yaml` contract (since 2026-10-14, `nsdl-security-json-v2.yaml` and `nsdl-security-mapping-v2.yaml`, decision 0007, then `nsdl-security-json-v3.yaml` and `nsdl-security-mapping-v3.yaml`, decision 0009, then `nsdl-security-json-v4.yaml` and `nsdl-security-mapping-v4.yaml`, decision 0010, then `nsdl-security-json-v5.yaml` and `nsdl-security-mapping-v5.yaml`, decision 0022; the shipped v4 files stay in `contracts/` unedited and only the version `application.yaml` names runs) and `urn:bond-platform:dataset:bse-debt-trades` maps to `bse-debt-bhavcopy-csv-v1.yaml` (since 2026-10-12, `bse-debt-bhavcopy-csv-v2.yaml` and `bse-debt-bhavcopy-mapping-v2.yaml`, decision 0004, then `bse-debt-bhavcopy-csv-v3.yaml` and `bse-debt-bhavcopy-mapping-v3.yaml`, decision 0023). `data.event_type` and each file's `job_id` are validated as neutral source metadata and used for routing/traceability; they do not select separate contracts. Filenames identify the ISIN or trade-date context only and never select field mappings. There is no per-file `processing_contract` field. Agreed (2026-10-02): processing is two-stage with two contracts per dataset. The dataset URN selects the stage-1 source-to-canonical contract (`nsdl-security-json-v1.yaml`, `bse-debt-bhavcopy-csv-v1.yaml`), which owns extraction, normalization, and validation into canonical records with snake_case canonical field names. Each has one stage-2 canonical-to-internal-model mapping contract (`nsdl-security-mapping-v1.yaml`, `bse-debt-bhavcopy-mapping-v1.yaml`) that names its `sourceContract`, consumes only validated canonical values, and owns targets, persistence policy, and lineage. Both contract versions are pinned at job admission. The standalone YAML files are authoritative over the illustrative snippets in section 6.
- All selected payload fields are optional. Unselected fields do not contribute mapped data.

Persist the supplied manifest and its source-file references; resolve `LastModified` and available version/checksum metadata from the objects for the previously agreed precedence rules. Reuse stable manifest inputs during retries. Do not add unlisted objects discovered under related prefixes. The manifest may list any number of JSON files, including multiple files that contribute to the same collection such as `security_cash_flows`; process each listed file with the single dataset contract selected by `dataschema`, using `job_id` only to preserve source traceability. Append/deduplicate normalized outputs under the existing ISIN rules. The filename ISIN must also equal the manifest's `inputs.isin_code` after the same normalization; a difference fails the request with `INVALID_SOURCE_FILENAME` (implementation choice 2026-10-03, as no separate code is defined). An empty normalized filename identifier cannot satisfy the mandatory source-identity requirement; agreed outcome: the whole request is `FAILED` with `INVALID_SOURCE_FILENAME` (for example `_ratings.json`) and no business-data changes, consistent with the mixed-ISIN rule.

### 13.2 Selected source paths

These paths identify the selected source data; internal names are in section 15 and the contract files.

| Source section | Selected paths |
|---|---|
| Issuer/security details | `$.isin`, `$.issuerName`, `$.issuerTypeOwner`, `$.instrumentType`, and since decision 0022 `$.secType`, `$.formerNameOne`, `$.formerNameTwo`, `$.formerNameThree`, `$.cin`, `$.issuerTypeNature` and the industry levels `$.macro`, `$.sector`, `$.industry`, `$.basicIndusrty` (NSDL's spelling) |
| Instrument dates and face value | `$.instrumentsVo.instruments.allotmentDate`, `$.instrumentsVo.instruments.redemptionDate`, `$.instrumentsVo.instruments.issuePrice`, since decision 0010 `$.instrumentsVo.instruments.totalIssueSize` and `$.instrumentsVo.instruments.seniorityRepayment`, and since decision 0022 `modeOfIssue`, `taxFree`, `incomeTaxSection`, `scheduledOpeningDate`, `scheduledClosingDate` and `actualClosingDate` of `$.instrumentsVo.instruments` |
| Guarantee (decision 0022) | `$.instrumentsVo.creditEnhancement.guarantee`; `$.instrumentsVo.creditEnhancement.guaranteeDetails[*]`: `guaranteedBy`, `guaranteeNature`, `otherDetails`, `guaranteePercent` |
| Redemption terms (decision 0022, from `{isin}_redemptions.json`) | `$.redemptionType`, `$.defaultedRedemption`; for `$.callOption` and `$.putOption` each: `specifiedDates`, `deadlineDate`, `notificationTime`, `discount` |
| Asset cover | `$.instrumentsVo.assetCover.securedFlag`, `$.instrumentsVo.assetCover.assetCvge`, `$.instrumentsVo.assetCover.assetCvrPercent`; `$.instrumentsVo.assetCover.assetList[*]`: `assetType`, `securityDetails`, `remarks` |
| Coupon | `$.coupensVo.couponDetails.couponRate`, `$.coupensVo.couponDetails.couponType` |
| Payment schedule | Contract-defined paths, including the sample `$.coupensVo.cashFlowScheduleDetails.cashFlowSchedule[*]`: `cashFlowsEvent`, `recordDate`, `dueDate`, `amountPayable`, `paymentDate`, `newFaceVal` |
| Interest payment schedule | `$.coupensVo.cashFlowScheduleDetails.interestCashFlowSchedule[*]`: the same six fields (decision 0007), except that the amount is read from `amountRedeem` because NSDL leaves `amountPayable` null in this list (decision 0009) |
| Listing status | `$.listingStatus` |
| Listings | `$.listingDetails[*]`: `exchangeName`, `listingDate` |
| Current ratings | `$.currentRatings[*]`: `creditRatingAgencyName`, `currentRating`, `outlook`, `ratingAction`, `creditRatingDate`, `ratingChangeDate`, `dateOfVerification` |
| Earlier ratings | `$.earlierRatings[*]`: the same seven rating fields |

The main instrument allotment date is selected; the date in `furtherIssueVo` is not. `redemptionCashFlowSchedule` is not selected. The top-level `instrumentRateFlag` and `earlierListingDetails` are not selected. Not selected either (requirement `bond-page-data`): `instrumentDesc` (about 200 characters of legal text), `creditEnhanceDetails[*]` and `creditEnhancementAvailed` (placeholders in every profiled file), `secTypeDesc`, `lei`, `issuerDetails[*]`, the redemptions file's `redemption[*]` list, `callIndicator`, `putIndicator`, and each option's `redemptionDate` and `additionalDetails` (always `-` in the 808 profiled sets). The option fields are free text: NSDL gives no structured option date, and the first date is worked out only when the screener reads the text (section 20.12, decision 0024).

### 13.3 Relationships

- Filename ISIN identifies the security shared by the files.
- Selected scalar issuer, instrument, coupon, and listing-status data are 1:1 with that security.
- Payment schedules, listings, and ratings are 1:N with that security.
- Current versus earlier rating source membership is retained.
- CSV trades are also 1:N with the security, maintaining their existing `(isin, tradeDate, exchangeName)` unique key and CSV update rules.
- `newIsin` is excluded from selected canonical fields and the internal model. If supplied, it is ignored like other unselected fields and remains only in the original source evidence.

### 13.4 Presence, normalization, and field validation

Preserve source primitives and JSONPaths in canonical history, distinguishing missing fields, explicit nulls, placeholders, valid values, and invalid values.

| Incoming value | Business-data action |
|---|---|
| Missing path | No update |
| Explicit JSON `null` | No update |
| Blank/whitespace-only string, `-`, or `N.A.` | No update |
| Valid populated value | Eligible for scalar update or collection append |
| Invalid populated value | Quarantine only that field; process other valid fields |

- JSON paths and property names match exactly, including case.
- Selected text fields accept JSON strings only. Trim surrounding whitespace and preserve letter case.
- A number, boolean, object, or array supplied for a selected text field is a field validation error; do not silently coerce it to text.
- Dates accept strings in `DD-MM-YYYY` and `YYYY-MM-DD`. Validate calendar dates strictly, normalize to ISO format, and use database dates.
- Impossible dates or unrecognized date formats quarantine only that field.
- Coupon rate accepts JSON numbers or numeric strings, with or without a trailing `%`. Examples `"8.94%"`, `"8.94"`, and numeric `8.94` all represent 8.94 percentage points, not a fraction of 0.0894. Since 2026-10-12 (decision 0004), a percent string is read only up to its first `%` (`keepBeforeFirstPercent`), so `"8.1% (cat I & II and 0.2% additn int for cat III)"` is 8.1. Text without a number before its first `%`, such as `"RESET RATE (REFER REMARKS)"`, is still `INVALID_DECIMAL`. The rule applies to every JSON percent, asset coverage included. An NSDL coupon rate is only the backup to the bhavcopy's (section 15.3).
- The agreed coupon representation carries an explicit unit: `{ "value": 8.94, "unit": "PERCENT" }`. It is `couponRate` on the security (section 20.1).
- `amountPayable` accepts JSON numbers and strings using the CSV-agreed Western/Indian comma grouping and dot decimal separator. Validate grouping before removing commas.
- Parse numbers exactly without intermediate floating-point conversion or rounding.
- Negative coupon rate and amount payable values quarantine only that field; zero is valid.
- Do not apply an upper percentage bound or other unagreed business constraints.

For an invalid scalar value, leave existing accepted data unchanged. Inside a collection entry, retain its valid selected values and field errors separately. Skip the entry if no selected field has a valid nonblank value; retain any errors for review. Agreed collection-entry identity: within a collection entry, a missing field, explicit `null`, placeholder (blank, `-`, `N.A.`), and an invalid value are all persisted as SQL `NULL` in the business row, and two `NULL`s compare as equal for deduplication (`IS NOT DISTINCT FROM` semantics; a unique index must use `NULLS NOT DISTINCT` or an equivalent normalized hash). For example `{Interest, dueDate 08-06-2027, amountPayable "89,400.00", recordDate "-"}` and `{Interest, dueDate 08-06-2027, amountPayable 89400, paymentDate null}` are the same entry and one row is stored. The distinction between missing, null, placeholder, and invalid remains only in canonical evidence and recorded errors.

### 13.5 Multiple files and scalar updates

- A nonblank valid scalar changes the stored value only if its normalized value differs from the existing value.
- A changed value updates the affected record's timestamp; an identical value causes no business-row update and does not change that timestamp.
- Nulls, placeholders, missing fields, and invalid fields never erase a valid existing value.
- For competing valid nonblank values in one request, the object with the latest S3 `LastModified` wins. Full object key breaks timestamp ties consistently.
- Proposed deterministic tie convention: ascending `(LastModified, objectKey)` processing, with the last eligible value winning.
- These comparisons apply per scalar field: a newer file with no usable value for a field does not erase an earlier valid contribution.
- Across requests, process the same ISIN sequentially in submission order, including retries. This ordering is distinct from within-request S3 object precedence.

### 13.6 Append-only collections

- Payment schedule, listing, rating and, since decision 0022, guarantee entries are append-only. Both NSDL cash-flow lists append to the same cash flows; each entry keeps its list as `source_category` (`SCHEDULE` or `INTEREST`), which is not part of its identity, so an entry identical in both lists is stored once (decision 0007).
- Deduplicate by filename ISIN, collection identity, and all selected normalized field values.
- An identical entry is skipped, including duplicates in one input, across its files, or from repeated submissions.
- A changed combination of selected values is a new entry; existing entries are neither overwritten nor deleted.
- Preserve rating collection identity so current and earlier provenance is not lost. The same values appearing in different source collections are not silently collapsed across collection identity.
- Missing, null, placeholder, or empty collection input does not delete accepted entries.
- Normalized comparison must treat equivalent numeric values consistently, for example numeric `89400` and string `"89,400.00"`, and equivalent accepted date formats consistently.
- A partially valid entry can be appended. If a subsequent submission supplies additional valid values, the resulting different tuple is appended rather than repairing the previous entry in place.

Append-only retention means an entry observed in `currentRatings` is not automatically removed when later data places it in `earlierRatings`. Agreed presentation of the current rating: it is derived at read time with no additional table or column. For each rating agency, the current rating is the `CURRENT`-category observation with the latest `rating_date`; when rating dates tie or are absent, the most recently recorded observation (`first_recorded_at`) wins. That rating remains current until a newer `CURRENT` observation for the same agency is recorded. All other observations are presented as history. An agency that no longer appears in later source data keeps its last current rating; absence is never treated as a withdrawal.

### 13.7 Execution, transaction, and failure handling

```text
Accept manifest request with idempotency key
  -> Load the manifest and establish its exact source-file list
  -> Validate total size and common filename ISIN before publication
  -> Read each JSON document
  -> Skip malformed JSON files with recorded errors
  -> Extract configured paths, preserving primitive types and JSONPaths
  -> Normalize and validate selected fields independently
  -> Resolve competing valid scalar values by S3 object precedence
  -> Form nonempty valid collection candidates and remove duplicates
  -> In one database transaction, apply changed scalars and new collection entries
  -> In the same transaction, recompute the bond's stored yields when a yield input changed (section 24.7)
  -> Finalize job status and change/error counts for polling
```

- Malformed JSON in one file skips that file and records an error; other files continue. Implementation choice (2026-10-05, PR 32): the code is `MALFORMED_JSON`, mirroring `MALFORMED_CSV`, as no separate code is defined; its message gives a line and column but never quotes the file. Implementation choice (2026-10-05, PR 35d, review finding AJ-6): a string or property name holding U+0000 also makes the file malformed, and a CSV header or record holding it makes the CSV `MALFORMED_CSV`, because PostgreSQL text and JSONB cannot store that character.
- Duplicate property names within the same JSON object make the file malformed; skip the file with an error instead of silently taking one value. The same property name in distinct objects is not a duplicate-property error.
- A structural type error quarantines the affected section while other valid sections continue. For example, an object supplied where `currentRatings` requires an array quarantines that collection. Record the failing JSONPath and expected/actual types; do not report an invalid structure merely as absent optional fields. Implementation choice (2026-10-05, PR 32): the error is `INVALID_TYPE`, recorded once per failing JSONPath however many selected fields sit under it; those fields fail without an error of their own. A collection entry that is not an object is quarantined the same way, with its own path such as `$.listingDetails[2]`.
- Field validation errors quarantine only the field, not the file or entire ISIN.
- Mixed filename ISINs invalidate the whole request, irrespective of any otherwise valid content.
- Publish all valid changes for the request in one transaction; any publication failure rolls back the complete set of business-data changes. Since decision 0020 that set includes the recomputed yield records of the bond (section 24.7).
- Retain source/canonical/error evidence independently for traceability and review, following the agreed canonical-history principle.
- Reuse API idempotency semantics, polling, and three total attempts for temporary failures from CSV. Content errors are not automatically retried.
- Serialize requests per ISIN; preserve ordering throughout retries. The queue group identity distinguishes JSON ISIN groups from CSV trade-date groups: `isin:{isin}` and `trade-date:{date}` (section 23.3).

### 13.8 Outcomes

| Evaluation outcome | Job status |
|---|---|
| Usable selected data, no validation/file errors | `COMPLETED` |
| Usable selected data with some field or file errors | `COMPLETED_WITH_ERRORS` |
| No usable selected data, invalid request, or exhausted temporary-failure attempts | `FAILED` |

Valid data already present unchanged counts as usable. Such a request succeeds with zero changes, or completes with errors if other fields/files fail. Payload ISIN mismatch is warning-only and does not by itself downgrade completion status.

Collection deduplication is normal successful behavior, not CSV-style duplicate quarantine. An input containing only unrecognized fields or no-update placeholders has no usable selected data. Counts for files, valid/invalid fields, skipped entries, changed scalars, and appended entries should be defined when the response/canonical model is finalized; do not reuse CSV row counts ambiguously.

### 13.9 Remaining JSON flow details and verification

No JSON flow details remain open: size limits are in section 1, partial collection-entry representation in section 13.4, and schemas in section 22.

Required verification includes:

- All selected paths from the five samples, independent of filename suffix; exact property casing and optional fields.
- Mixed filename ISIN rejection versus warning-only payload mismatch.
- Empty manifest, missing listed JSON files, combined size limit, and source-manifest stability across retries.
- Placeholder/no-update handling without erasing existing scalar values.
- Strict dates, exact numbers, percentage unit normalization, and text-type errors.
- Field-only quarantine, malformed-file skipping, and all-invalid/all-empty outcomes.
- Deterministic scalar precedence, unchanged-value no-op timestamps, and per-ISIN request ordering.
- Append-only collection semantics, partial entries, same-request duplicates, and repeated submissions.
- Atomic publication rollback, successful no-change requests, and redelivery after commit.

## 14. Trade-first security enrichment

### 14.1 Agreed behavior

Trades arrive before security details by design. Security details are fetched only for securities that have traded, rather than preloading the full universe.

- Security details explicitly contain `isin` as their primary identifier.
- When publishing an accepted CSV trade, create a minimal security record containing only its ISIN if no security exists. Processing metadata is separate from these business attributes.
- Trigger a security-details event when an accepted trade inserts a previously nonexistent ISIN into `securities_data.securities`. Since 2026-10-13 (decision 0005), an accepted trade also triggers one for an existing security under three conditions: after the trade's own coupon rate is stored, it still lacks a coupon rate, cash flows, current ratings, or a collateral status (the gaps of section 20.5; decision 0008); fewer than 3 requests were made for it, the first plus two retries; and the latest was at least 1 day ago. There is no periodic refresh: the 30-day refresh of decision 0005 was removed by decision 0008. Otherwise an existing security does not trigger a new event, whether fully populated, partially populated, or ISIN-only.
- Quarantined CSV rows do not trigger security creation or enrichment requests.
- JSON processing later enriches the same ISIN using the agreed scalar and collection rules. It does not create another identity or replace accepted trades.
- Security-details retrieval is asynchronous; successful trade publication does not wait for it to finish.

### 14.2 CloudEvents contract and reliable publication

Use the released [CloudEvents v1.0.2 specification](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) and [JSON event format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md). Its wire attribute is `specversion: "1.0"`, not `"1.0.2"`. The required envelope attributes are `specversion`, `id`, `source`, and `type`; our application contract additionally requires the fields shown below.

One event represents the occurrence of a committed request to retrieve security details. It does not represent successful retrieval. The existing download service is the consumer. The security-details queue is separate from the file-processing queue. The event type and payload follow the existing fetch-service contract shown below.

#### External queue ownership and configuration

The security-details queue is supplied by its external owner, not provisioned by this service's Terraform. AWS identifies it with an ARN; the application also needs its queue URL because [SQS SendMessage](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html) addresses the destination using `QueueUrl`.

Proposed deployment inputs are `security_details_queue_arn` and `security_details_queue_url`, injected into application configuration as appropriate. The queue's region and Standard/FIFO type must be provided or resolved during configuration. If FIFO is supplied, the publisher must supply the required message-group and deduplication parameters; the external queue type is not implicitly fixed by this document's separate internal-processing FIFO proposal.

This project's Terraform may configure its own Lambda function-role permission to send messages to the supplied ARN. Queue policies, queue creation/deletion, retention, redrive/DLQ configuration, and encryption-key ownership remain with the external owner. Any customer-managed-key permissions required for sending must be coordinated with that owner. Do not put the external queue or its DLQ under this project's Terraform resource lifecycle, including via import. Terraform destruction for this service must leave them intact.

SQS delivery failures continue to use the durable outbox retry behavior. The CloudEvent `source` URI remains the producer identity, not the supplied queue ARN or URL. This ownership decision applies to the outbound ISIN details-request queue; it does not change the separate file-processing queue design.

```json
{
  "specversion": "1.0",
  "id": "bfed74ba-84ee-45b6-8a7a-50fbb53a0cbb",
  "source": "urn:bond-platform:structured-file-processing",
  "type": "com.bondplatform.data.pull.requested.v1",
  "subject": "isin/INE831R08076",
  "time": "2026-09-26T10:00:00Z",
  "datacontenttype": "application/json",
  "data": {
    "schema_version": 1,
    "event_type": "nsdl-bond-data",
    "inputs": {
      "isin_code": "INE831R08076"
    }
  }
}
```

Application field contract:

| Field | Application meaning/rule |
|---|---|
| `id` | UUID generated once when the durable enrichment request is created; persist it in the outbox |
| `source` | Stable configured producer identity including environment; not a container ID, queue URL, or download URL |
| `type` | Existing fetch-service routing type `com.bondplatform.data.pull.requested.v1` |
| `subject` | `isin/` followed by exactly the normalized `data.inputs.isin_code` |
| `time` | UTC time recorded when the durable request is created; not reset on delivery retries |
| `datacontenttype` | `application/json`, describing the nested payload |
| `data.schema_version` | Required integer `1` |
| `data.event_type` | Required value `nsdl-bond-data` |
| `data.inputs.isin_code` | Required nonblank, trimmed uppercase ISIN; retain the agreed absence of format/check-digit validation |

CloudEvents identifies duplicates by `(source, id)`; its timestamp uses RFC 3339. The fetch service owns interpretation of `data.event_type` and `data.inputs`; the processor must produce the exact snake_case names shown above. For manifest ingestion, `type` is `com.bondplatform.dataset.manifest.v1` and `dataschema` is the dataset contract URN used to select the processor-owned YAML contract. The identifiers and validation rules in the table are our service contract, not additional requirements imposed by CloudEvents.

SQS transport convention: serialize one complete CloudEvent as UTF-8 JSON in `MessageBody`. Use an application-defined string message attribute `contentType=application/cloudevents+json` to identify the envelope. This is our SQS convention, not a claimed standard SQS protocol binding. Keep `data` as a JSON object rather than a string containing serialized JSON. The queue destination remains deployment configuration, outside the event. No EventBridge or SNS wrapper is needed for this direct SQS path.

In the same PostgreSQL transaction as the accepted trades, insert missing securities and persist an outbox event only for each ISIN actually inserted by this transaction. Send only committed events to SQS: the committing invocation sends them, and the daily sweeper retries any still pending (section 23.4). Do not send an event directly before commit: the trade could subsequently roll back. Do not rely on a one-off send after commit without a durable outbox: a crash could otherwise lose the request.

A temporary SQS failure leaves the event pending for delivery; it does not undo committed trades or require republishing the CSV. Track delivery failure/retry independently from the completed trade-processing job.

### 14.3 Event deduplication without a separate enrichment table

The user has removed the proposed `security_enrichment_requests` table. Do not create a separate enrichment lifecycle or per-field completeness tracker. The outbox tracks event delivery; existing JSON ingestion/job records track processing results. The download service owns its fetch execution state.

Every send, from either path, preserves the same CloudEvent envelope across retries. The consumer durably deduplicates by `(source, id)`; transport retries must not start duplicate download jobs. A genuinely new intentional fetch request receives a new event ID. SQS transport identity is not business identity.

Use the database insert result as the trigger, rather than an unchecked read followed by an insert. Proposed PostgreSQL implementation: `INSERT ... ON CONFLICT (isin) DO NOTHING RETURNING isin`; create an outbox event only for a returned ISIN. Execute the security insert, accepted trade publication, and event intent in one transaction. The ISIN primary key ensures concurrent transactions cannot both create the same security and trigger new initial events.

Repeated trades and retries find the existing security and create no new details-request event, except for a security without a coupon rate under decision 0005. `details_request_count` and `details_requested_at` on the security count those requests; they are updated in the same transaction as the event, and they leave `updated_at` alone. A failed transaction rolls back both security creation and its event intent; a retry can then create both together. Outbox delivery retries resend the original event, independently of the new-security trigger. An existing ISIN-only record with no prior event is not automatically backfilled by this flow.

### 14.4 Completion boundary and unresolved details

The agreed trigger is creation of a previously nonexistent security during accepted-trade processing. Do not check individual data points or infer completeness to decide whether to publish. Later trades initiate a fresh fetch for an existing ISIN only as decisions 0005 and 0008 allow: a security missing a coupon rate, cash flows, current ratings, or a collateral status is requested again, at most three times in all and a day apart. Any future manual retry/refresh feature is separate from this trigger and is not part of the currently agreed automatic flow.

The existing download service consumes this queue, retrieves the security JSON, writes completed immutable S3 files and their manifest, and calls `POST /v1/event-ingestions`. Its own LLD governs durable admission and SQS acknowledgment. The handoff carries a complete manifest rather than a prefix to scan.

The fetch-service contract uses its delivery run ID as `Idempotency-Key`, preserving it across delivery retries. Its request includes `event_id`, `run_id`, manifest location, and dataset fingerprint. Retain those identities to correlate the original trigger with the processing job. This replaces the earlier proposed derived event-ID hash for the return-call key. Changed payload under the same key remains an idempotency conflict.

The downloader stops after the processor durably accepts with HTTP 202; it does not poll for business completion. Successful delivery does not establish that security details were applied. The JSON job still exposes completion/partial-error/failure status through read APIs. Subsequent trades do not automatically create replacement fetch requests. Tables and indexes are in section 22.

### 14.5 Verification

- First accepted trade creates the placeholder security, trade, and durable event intent together.
- A transaction rollback publishes neither trade changes nor a security-details event.
- Multiple or concurrent accepted trades for a new ISIN result in one security insert and one initial outbox event.
- Existing securities, including ISIN-only securities without an earlier event, do not generate new events from subsequent trades.
- Quarantined trades create no enrichment work.
- SQS failure/crash after trade commit leaves a recoverable outbox event.
- Duplicate event delivery does not create duplicate downstream fetch jobs.
- JSON enrichment associates with the original ISIN and preserves existing daily trades.
- Validate required event attributes, the known event type/version, normalized payload ISIN, and matching subject before creating a download job.
- Preserve event identity and occurrence time through outbox retries, queue redelivery, and recovery.
- Repeated downstream manifest submissions reuse the fetch-service run-ID key and return the same processing job with HTTP 202.
- Unknown additive fields can be ignored; unsupported event major versions and malformed envelopes must not trigger a fetch and need a recorded delivery failure under the eventual dead-letter policy.

## 15. Internal model review — agreed field names

Agreed project convention:

| Layer | Convention | Examples |
|---|---|---|
| Java classes/records | UpperCamelCase | `Security`, `DailyTrade` |
| Java fields and methods | lowerCamelCase | `issuerName`, `exchangeName`, `updatedAt` |
| Application JSON properties | lowerCamelCase | `issuerName`, `couponRate`, `sourceJobId` |
| PostgreSQL schemas, tables, columns | lowercase snake_case | `issuer_name`, `exchange_name`, `updated_at` |
| Constants/enum values | UPPER_SNAKE_CASE | `PERCENT`, `COMPLETED_WITH_ERRORS` |

This is a project convention, not a universal JSON/SQL naming standard. Java field naming follows the [Google Java Style Guide](https://google.github.io/styleguide/javaguide.html#s5.2.5-non-constant-field-names). Lowercase SQL names avoid case-sensitive quoted identifiers under [PostgreSQL identifier rules](https://www.postgresql.org/docs/16/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS). Map Java names to SQL column names explicitly in the persistence layer. Tables use plural names; agreed schema and business-table names are in section 17.

Preserve external source property names exactly in source contracts and raw evidence. CloudEvents standard envelope attributes retain their prescribed spelling, such as `specversion` and `datacontenttype`; do not convert them to camelCase. The event `data` payload follows application JSON naming.

The proposed security record uses ISIN identity and the selected issuer, instrument, coupon, and listing-status fields plus creation/update timestamps. The user has removed `newIsin`; it must not appear in the accepted internal model or new database schema.

### 15.1 Asset-cover naming and expanded scope

Agreed mapping: `$.instrumentsVo.assetCover.securedFlag` maps to `collateralStatus` in Java/API JSON and `collateral_status` in PostgreSQL. This is a text value such as `Unsecured`, not a boolean. It replaces the proposed internal names `securedFlag` and `securityStatus`; the external source path remains unchanged.

The entire supplied `assetCover` structure is selected. A second, populated sample establishes the structure below; these internal names and types have been agreed.

| Source relative to `$.instrumentsVo.assetCover` | Internal Java/API field | Type |
|---|---|---|
| `securedFlag` | `collateralStatus` | Text |
| `assetCvge` | `assetCoverageBasis` | Text, for example `Principal + Interest` |
| `assetCvrPercent` | `assetCoverage.value` | Exact decimal, for example `100` |
| Declared unit | `assetCoverage.unit` | `PERCENT` |
| `assetList[*]` | `collateralAssets[]` | 1:N collection associated with ISIN |
| `assetList[*].assetType` | `collateralAssets[].assetType` | Text |
| `assetList[*].securityDetails` | `collateralAssets[].collateralDescription` | Text |
| `assetList[*].remarks` | `collateralAssets[].remarks` | Optional text |

```json
{
  "isin": "INE831R08076",
  "collateralStatus": "Secured",
  "assetCoverageBasis": "Principal + Interest",
  "assetCoverage": {
    "value": 100,
    "unit": "PERCENT"
  },
  "collateralAssets": [
    {
      "assetType": "Book Debts / Receivables",
      "collateralDescription": "Secured by Vehicle Finance Loan Receivables/LAP Receivables.",
      "remarks": null
    }
  ]
}
```

The ISIN in this illustrative object is filename-derived, not a newly required field within the source asset-cover section. Preserve native JSON values and exact JSONPaths in canonical evidence. Original source names do not change. PostgreSQL names will follow the agreed snake_case convention, with final tables/columns reviewed separately.

### 15.2 Asset-cover validation and history

- Coverage accepts JSON numbers and numeric strings with an optional `%`: `100`, `"100"`, and `"100%"` represent 100 percent.
- Preserve decimal precision; zero and values above 100 are allowed. Negative values quarantine only the coverage field.
- Collateral assets follow the agreed append-only collection policy: compare all selected normalized fields within ISIN/collection, skip identical entries, and append distinct entries without updating or deleting historical records.
- Retain source lineage and the first-recorded timestamp for a distinct asset entry. Do not add a per-submission collection-membership model now. Consequently, this collection is distinct observed history, not a complete chronology of removals or returns to a previously seen value.
- `Unsecured` makes coverage basis, coverage value/unit, and collateral assets inapplicable in the current security view. Clear current coverage values and expose no applicable assets, preserving historical asset records separately. This is a deliberate exception to the ordinary JSON null/no-update rule, triggered by an explicit valid unsecured status.
- If an asset-cover section explicitly states `Unsecured` but supplies meaningful coverage values or nonempty assets, log and persist a data-consistency error. Ignore the conflicting coverage and do not append those supplied assets; apply the valid unsecured status. Retain conflicting raw values and paths for review. Nulls, placeholders, and an empty asset list do not themselves create this conflict.
- The proposed code is `CONFLICTING_COLLATERAL_DATA`. The agreed job outcome is `COMPLETED_WITH_ERRORS` when applying a valid unsecured status while ignoring conflicting collateral data.
- Implementation choices (2026-10-05, PR 34): the conflict is checked per file, before precedence, because it is the asset-cover section itself that contradicts its status. A file whose own `securedFlag` is `Unsecured` and which supplies a usable coverage basis, coverage, or accepted asset entry records one `CONFLICTING_COLLATERAL_DATA` per such value, with its JSONPath; an asset entry's `rawValue` is an object of its selected values as read, keyed by source property (missing values left out); the entry's full evidence stays in the canonical file. Those values are dropped, so they can neither win precedence nor be appended. Clearing and suppression then follow the request's winning status. Owner decision (2026-10-05, AH-2): the status matches `Unsecured` in any letter case, for screening, clearing and the read API's asset presentation; the stored text keeps its case (section 13.4).

Agreed v1 presentation: while `collateral_status` is `Secured`, the read API returns every collateral asset recorded for the ISIN with its `first_recorded_at`; while it is `Unsecured`, it returns none. If a security becomes secured again, all previously recorded assets are presented again together with any new ones. The API does not claim which assets belong to the latest source file; do not infer current collection membership from this append-only history. Per-submission membership tracking stays deferred.

### 15.3 Security field names

| Internal field | Database column | Source/meaning |
|---|---|---|
| `isin` | `isin` | Primary security identity |
| `issuerName` | `issuer_name` | `issuerName` |
| `issuerOwnershipType` | `issuer_ownership_type` | `issuerTypeOwner`, such as `Non PSU` or `Public Sector Undertaking (PSU)` |
| `instrumentType` | `instrument_type` | `instrumentType` |
| `allotmentDate` | `allotment_date` | Main instrument `allotmentDate` |
| `redemptionDate` | `redemption_date` | Scheduled `redemptionDate`; retain this name rather than maturity date |
| `originalFaceValue` | `original_face_value` | Instrument `issuePrice`; exact non-negative decimal, JSON number or grouped numeric string |
| `totalIssueSize` | `total_issue_size` | Instrument `totalIssueSize`, in crore rupees as NSDL gives it; exact non-negative decimal (decision 0010) |
| `seniorityRepayment` | `seniority_repayment` | Instrument `seniorityRepayment`, such as `Senior` or `Subordinate Tier 1` (decision 0010) |
| `collateralStatus` | `collateral_status` | `securedFlag` |
| `assetCoverageBasis` | `asset_coverage_basis` | `assetCvge` |
| `assetCoverage.value` | `asset_coverage_value` | Exact percentage value |
| `assetCoverage.unit` | `asset_coverage_unit` | `PERCENT` |
| `couponRate.value` | `coupon_rate_value` | Exact coupon percentage |
| `couponRate.unit` | `coupon_rate_unit` | `PERCENT` |
| — | `coupon_rate_source` | `BSE_BHAVCOPY` or `NSDL`: which dataset supplied the stored rate; internal, not in the read API |
| — | `coupon_rate_trade_date` | For a bhavcopy rate, the trade date of the bhavcopy that supplied it; internal |
| `couponType` | `coupon_type` | `couponType` |
| `listingStatus` | `listing_status` | Root `listingStatus` |
| `securityName` | `security_name` | `secType`, NSDL's descriptive bond name, such as `SHRIRAM FINANCE LIMITED TR-I SR-V 9.4 NCD 12JL28` (decision 0022) |
| `formerIssuerName1` to `formerIssuerName3` | `former_issuer_name_1` to `former_issuer_name_3` | `formerNameOne` to `formerNameThree` (decision 0022) |
| `issuerCin` | `issuer_cin` | `cin`, the issuer's corporate identity number (decision 0022) |
| `issuerNature` | `issuer_nature` | `issuerTypeNature`, such as `NBFC`, `Bank` or `Other` (sent with trailing spaces; trimmed like every text) (decision 0022) |
| `industryMacro`, `industrySector`, `industry`, `industryBasic` | `industry_macro`, `industry_sector`, `industry`, `industry_basic` | The four industry levels `macro`, `sector`, `industry` and `basicIndusrty`, coarsest first; `industry_basic` is the finest (decision 0022) |
| `issueMode` | `issue_mode` | Instrument `modeOfIssue`, such as `Public Issue` or `Private Placement (EBP)` (decision 0022) |
| `taxFree` | `tax_free` | Instrument `taxFree`, `Yes` or `No` as sent (decision 0022) |
| `incomeTaxSection` | `income_tax_section` | Instrument `incomeTaxSection`, such as `Under Section 10(15)(iv)(h)` (decision 0022) |
| `subscriptionOpeningDate` | `subscription_opening_date` | Instrument `scheduledOpeningDate` (decision 0022) |
| `subscriptionScheduledClosingDate` | `subscription_scheduled_closing_date` | Instrument `scheduledClosingDate` (decision 0022) |
| `subscriptionActualClosingDate` | `subscription_actual_closing_date` | Instrument `actualClosingDate` (decision 0022) |
| `guaranteeStatus` | `guarantee_status` | `creditEnhancement.guarantee`, such as `Guaranteed` or `Not guaranteed` (decision 0022) |
| `redemptionType` | `redemption_type` | Redemptions file `redemptionType`, such as `Full Redemption` (decision 0022) |
| `defaultedRedemption` | `defaulted_redemption` | Redemptions file `defaultedRedemption` (decision 0022) |
| `callOptionDates`, `callOptionDeadline`, `callOptionNotice`, `callOptionPriceBasis` | `call_option_dates`, `call_option_deadline`, `call_option_notice`, `call_option_price_basis` | `callOption.specifiedDates`, `.deadlineDate`, `.notificationTime` and `.discount`, as free text (decision 0022) |
| `putOptionDates`, `putOptionDeadline`, `putOptionNotice`, `putOptionPriceBasis` | `put_option_dates`, `put_option_deadline`, `put_option_notice`, `put_option_price_basis` | The same four fields of `putOption` (decision 0022) |
| `createdAt` | `created_at` | Record creation timestamp |
| `updatedAt` | `updated_at` | Last actual business-value change |

The fields of decision 0022 are stored as NSDL sends them, trimmed: only the global no-value set (section 13.4) is no value, so `NA`, `Nil` or `Not Applicable` are stored. None of them is a detail counted by `GET /v1/metrics` (section 20.5) or by the missing-detail requests (section 14.4).

Only ISIN is mandatory at creation. Field-level canonical lineage is separate from these business attributes; a single source reference cannot describe all scalar fields because they can originate from different files/jobs.

Coupon rate precedence (decision 0004, 2026-10-12):

- The bhavcopy's `COUP0N (%)` is the primary source. Among bhavcopies, the latest trade date wins.
  - A bhavcopy for an older trade date never replaces a newer one's rate.
  - A different rate from the same or a later trade date replaces the rate, its source, its `field_sources` reference, and `updated_at`.
  - The same rate from a later trade date only moves `coupon_rate_trade_date` forward; it is not a change to the security.
- NSDL's `couponRate` is the backup. It is stored only while no bhavcopy has supplied a rate. A rate with no source, stored before V7 or written by the previous release during a migration, counts as NSDL's.
- A CSV job locks the securities whose rates it reports in ISIN order, in its publication transaction. A JSON job reads the stored source under the row lock it already holds. So a bhavcopy and an NSDL request for the same security cannot interleave.
- A rate that differs numerically from the other source's stored rate is logged as a warning (`Coupon rates differ`, with job, ISIN, and both values). It is not an error (section 16).

### 15.4 Payment schedule field names

Agreed mapping: filename ISIN to `isin`; `cashFlowsEvent` to `eventType`; retain `recordDate`, `dueDate`, `amountPayable`, and `paymentDate`; `newFaceVal` to `newFaceValue` (added 2026-10-02). Corresponding columns are `isin`, `event_type`, `record_date`, `due_date`, `amount_payable`, `payment_date`, and `new_face_value`. `newFaceValue` is the face value after the event; NSDL supplies it on `Partial Redemption` events and sends a placeholder otherwise, so it is empty for other events. It is an exact non-negative decimal accepted as a JSON number or grouped numeric string, and it is part of the entry's identity like every other selected field.

Each distinct schedule entry also has its own identifier, first-recorded timestamp, and source lineage. It follows the agreed append-only identity based on selected normalized business values, not those generated metadata fields.

### 15.5 Listing field names

Agreed fields are `isin`, `exchangeName`, and `listingDate`, mapped to `isin`, `exchange_name`, and `listing_date`. `listingStatus` belongs to the security record, not each listing entry. Each distinct listing has its own identifier, first-recorded timestamp, and source lineage.

### 15.6 Rating field names

| Source | Internal field | Database column |
|---|---|---|
| Filename ISIN | `isin` | `isin` |
| `creditRatingAgencyName` | `ratingAgencyName` | `rating_agency_name` |
| `currentRating` | `rating` | `rating` |
| `outlook` | `outlook` | `outlook` |
| `ratingAction` | `ratingAction` | `rating_action` |
| `creditRatingDate` | `ratingDate` | `rating_date` |
| `ratingChangeDate` | `ratingChangeDate` | `rating_change_date` |
| `dateOfVerification` | `verificationDate` | `verification_date` |
| Source array membership | `sourceCategory` | `source_category` |

`sourceCategory` is `CURRENT` or `EARLIER`, preserving the source array. It is an observation label, not proof that a previously stored rating remains currently effective. Each distinct rating retains an identifier, first-recorded timestamp, and source lineage. Include source category in collection identity as already agreed.

### 15.7 Daily trade field names

Agreed internal fields are `isin`, `tradeDate`, `exchangeName`, `securityCode`, `openPrice`, `highPrice`, `lowPrice`, `closePrice`, `tradedVolume`, `numberOfTrades`, `turnover`, `faceValue`, and since decision 0023 `securityShortName` (BSE's `sc_name`). Database columns are their snake_case equivalents. Retain creation/update timestamps and canonical lineage. The unique key is `(isin, tradeDate, exchangeName)`.

### 15.8 Guarantee field names

Decision 0022. Each distinct entry of `creditEnhancement.guaranteeDetails[*]` is a row of `security_guarantees`:

| Source | Internal field | Database column |
|---|---|---|
| Filename ISIN | `isin` | `isin` |
| `guaranteedBy` | `guaranteedBy` | `guaranteed_by` |
| `guaranteeNature` | `guaranteeNature` | `guarantee_nature` (`Corporate`, `Goverment` as NSDL spells it, `Personal`, as sent) |
| `otherDetails` | `otherDetails` | `other_details` |
| `guaranteePercent` | `guaranteePercent` | `guarantee_percent`, an exact non-negative decimal (NSDL sends 100, 50 or 25) |

An entry whose four values are all no value (761 of 808 profiled files carry one) stores nothing (section 13.4). A personal guarantor's name is stored, because NSDL publishes it and its nature is needed to withhold it; it is never sent by a read API (section 20.12) and never logged. The source contract marks `guaranteedBy`, `guaranteeNature` and `otherDetails` `withholdRawValue: true`, so an invalid value of them is not shown by the job error routes either (section 16); `guaranteePercent`, a number, is shown as any invalid value is. Each row keeps an identifier, first-recorded timestamp and source lineage like the other collections.

Business-table names are recorded in section 17. Types, constraints, and processing tables are in section 22.

## 16. Combined job-error review

Agreed approach for both CSV and JSON: `GET /v1/processing-jobs/{jobId}` returns status, processing counts, total error count, and a preview of at most the first five errors. Return all errors when fewer than five exist and an empty array when there are none. Each preview entry includes its source filename, CSV record number or JSONPath when applicable, error code, and message. A separate paginated endpoint returns the complete list. Store reviewable errors in PostgreSQL; application logs are supplementary and are not the sole user-facing record. Downloadable reports are deferred. Non-blocking warnings, including a payload ISIN that differs from the filename-derived ISIN, remain application-log entries only and are excluded from `errorCount`, error previews, and the paginated error endpoint.

Public status and error responses expose the source filename and logical location (CSV record number or JSONPath) for review, but never expose S3 bucket names, S3 keys, S3 version IDs, presigned URLs, or upstream `source_url` values. S3 lineage remains available to internal operators through protected infrastructure access and persisted processing records.

Response shape (final contract in section 20.3 and the read OpenAPI document):

```json
{
  "jobId": "job-123",
  "status": "COMPLETED_WITH_ERRORS",
  "errorCount": 1,
  "errors": [
    {
      "errorId": "error-123",
      "code": "CONFLICTING_COLLATERAL_DATA",
      "sourceFile": "INE831R08076_instruments.json",
      "path": "$.instrumentsVo.assetCover.assetCvrPercent",
      "rawValue": 100,
      "message": "Asset coverage was supplied for an Unsecured instrument.",
      "actionTaken": "Ignored supplied coverage and cleared current coverage values."
    }
  ],
  "hasMoreErrors": false,
  "errorsUrl": "/v1/processing-jobs/job-123/errors"
}
```

Each error identifies the source file/object, the JSONPath or CSV record/column, rejected source value where applicable, stable error code, explanation, and action taken. File/request errors need not have a field path. Persistent error IDs make inline preview entries identifiable in the full list. Attempt identity and canonical references support traceability without combining retry histories into misleading final-job counts.

Agreed: include the original invalid field value as `rawValue` in both the status preview and paginated error responses. For example, an invalid allotment date exposes `rawValue: "32-13-2026"` alongside its path and validation message. Use the source value before normalization, not the attempted converted value. Omit `rawValue` when no source value exists (such as a missing field); do not invent an empty string. Agreed presentation limit: show at most the first 1,000 Unicode characters of an invalid text value in `rawValue`, with `rawValueTruncated: true` when shortened and `false` otherwise. This applies to both inline previews and paginated errors. Truncation is for API presentation only; retain the full value in stored evidence. Never split a Unicode character. Large object/array values use a serialized JSON text preview subject to the same limit; their full structure remains in evidence.

**Withheld raw values** (decision 0022). A JSON source contract may mark a selected field `withholdRawValue: true` because its value may name a person. The key is optional on any scalar or collection field of a JSON contract and is `false` when absent; a value other than `true` or `false` fails startup like any malformed key (implemented by task D-1a, 2026-12-22). A field error of such a field is stored without its raw value (`validation_issues.raw_value` is `NULL`), so both public error routes, `GET /v1/processing-jobs/{jobId}` (the preview) and `GET /v1/processing-jobs/{jobId}/errors`, omit `rawValue` and send `rawValueTruncated: false`, as for an error without a source value; the error's message never quotes a value. The value stays only in internal evidence: the canonical file in the service's bucket and `rejected_records`, which no public route reads (section 23.5). `nsdl-security-json-v5` marks `guaranteed_by`, `guarantee_nature` and `other_details` of `guarantees` (section 15.8); `guarantee_percent` keeps its raw value. A structure error on the guarantee list or one of its entries (`INVALID_TYPE`, section 13.7) carries no raw value in any case. The withheld value is not logged either.

The preview count limit is five. `errorCount` is the full error count, not the preview length; `hasMoreErrors` is true when more errors exist than are shown. `GET /v1/processing-jobs/{jobId}/errors` returns up to 50 errors per page and an opaque cursor `nextToken` when additional errors exist. The client supplies that token as the next request's `pageToken`; it must be treated as opaque and may expire. Implementation choice (2026-10-05, PR 37): the token is URL-safe Base64 of a version, the length of the list's identity, the list it belongs to (the job and its normalized filter) and the last sort key returned (PR 39a: the length keeps one list's identity from reading as the start of another's), followed by a SHA-256 check value; a changed token, or one used with another job or filter, is a `400`. It is not signed with a secret, as a forged token could only point elsewhere in a list whose every page the caller may read; tokens do not expire in v1. The endpoint supports one optional `isin` query filter; trim and uppercase it before matching the persisted normalized ISIN. No other error filters are supported in v1. For example, 120 errors require pages of 50, 50, and 20 entries. The preview must also have bounded size; warnings are log-only and attempt selection is agreed below. Inline and paginated results must come from the same persisted errors with consistent ordering. A status summary describes applied results, not merely intended actions before transaction commit.

Agreed attempt selection: `errorCount`, the inline preview, and the paginated error endpoint present only the errors of the final applicable attempt. Temporary failures of earlier attempts (for example S3 unavailability on attempt 1 before a successful attempt 2) are retained in internal attempt records and application logs for troubleshooting and are not returned by the public error-review API. This is consistent with counts describing the final attempt rather than a sum across retries. Implementation choice (2026-10-05, PR 36): the final attempt is the run with the highest attempt number. Its own failure code, if any, is its first error: no field or path, the run's ID as `errorId`, the failure detail as message, and the job's source file only when it lists exactly one. Its stored issues follow in sequence order. `errorCount` is the larger of the job's stored error count and the final run's stored issues, plus the run's own failure: the stored count outlives the one-year cleanup (section 21.1), and a failed job stores none (PR 36 review AM-1). `counts` holds exactly the dataset's agreed names, in their agreed order, `null` where nothing was stored.

## 17. Schema and table naming

### 17.1 Agreed namespaces and business tables

Use `securities_data` for accepted security reference data, scheduled cash flows, listings, credit-rating observations, collateral history, and daily market aggregates. This name covers both reference and market data; `market_data` alone was less descriptive of the full scope.

Use `data_processing` for ingestion jobs and attempts, source-file references, canonical evidence, validation/quarantine issues and transactional outbox bookkeeping. These are operational processing records, not accepted securities-domain records.

| Qualified table name | Record meaning |
|---|---|
| `securities_data.securities` | One security identified by ISIN, including an initial ISIN-only record |
| `securities_data.security_cash_flows` | Distinct scheduled interest/redemption cash-flow observations, from NSDL's scheduled and interest lists |
| `securities_data.security_listings` | Distinct exchange listing observations |
| `securities_data.security_ratings` | Distinct credit-rating observations with current/earlier source category |
| `securities_data.security_collateral_assets` | Distinct append-only collateral asset observations |
| `securities_data.security_guarantees` | Distinct append-only guarantee observations (decision 0022) |
| `securities_data.security_daily_market_summaries` | One aggregate for `(isin, trade_date, exchange_name)`, containing OHLC, volume, trade count, and turnover |
| `securities_data.security_reported_trade_summaries` | One BSE reported-trades row (`icdm`) for `(isin, trade_date, exchange_name)`: weighted average price and yield, last traded price, turnover, face value, coupon and maturity (decision 0027, section 26.2) |
| `securities_data.security_price_bases` | One price-basis decision per bond with its evidence counts (decision 0028, section 26.2) |

Earlier references to a daily trade/current trade describe the aggregate in `security_daily_market_summaries`; no individual trade-execution table is intended. A future table for actual executions would be a different entity. Keep the existing approved column names, including `trade_date`.

### 17.2 Naming rationale and implementation convention

[PostgreSQL schemas](https://www.postgresql.org/docs/15/ddl-schemas.html) support logical grouping and namespacing. These two namespaces separate business purpose while retaining one database and transactions across schemas.

Use lowercase snake_case and unquoted identifiers, meaningful complete words, and plural entity table names. Avoid technical prefixes such as `tbl_`, environment names in table names, and file-format suffixes such as `_csv` or `_json` for shared business tables. The source format belongs in processing metadata. Retain `security_` in related business tables as requested, so names remain meaningful in logs and tools that omit the schema.

Singular/plural choice is a project convention rather than a financial standard; [published SQL naming guidance](https://www.sqlstyle.guide/) favors consistency and descriptive collective/plural names. PostgreSQL's usual identifier limit is 63 bytes, so check generated constraint/index names as well as table names. Use schema-qualified names in migrations and explicit persistence mappings.

Do not label accepted observation tables `current_*`: append-only records do not automatically represent the latest state. Processing/canonical history remains separate from the accepted observations. Processing tables are in section 17.5; definitions in section 22; retention in section 21.1.

### 17.3 Agreed primary keys and security foreign keys

| Business table | Primary key |
|---|---|
| `securities` | `isin` |
| `security_cash_flows` | UUID `id` |
| `security_listings` | UUID `id` |
| `security_ratings` | UUID `id` |
| `security_collateral_assets` | UUID `id` |
| `security_guarantees` | UUID `id` |
| `security_daily_market_summaries` | Composite `(isin, trade_date, exchange_name)`; no additional UUID |
| `security_reported_trade_summaries` | Composite `(isin, trade_date, exchange_name)`, like the daily summaries (V17) |
| `security_price_bases` | `isin` (V17) |

Each child table has an ISIN foreign key to `securities_data.securities(isin)` with `ON DELETE RESTRICT`. A security cannot be deleted while related business records exist. This applies to both append-only collections and daily market summaries. Column types for ISIN must match across these tables.

UUID identity does not replace business duplicate prevention. Append-only collection entries still need the agreed deduplication by ISIN, collection identity, and selected normalized values; enforcement is a `NULLS NOT DISTINCT` unique index (section 22.1).

### 17.4 Agreed timestamps and dates

- Use PostgreSQL `TIMESTAMPTZ` for recorded instants and return API timestamps in UTC.
- `securities` and `security_daily_market_summaries` have `created_at` and `updated_at`.
- Append-only cash flows, listings, ratings, and collateral assets have `first_recorded_at`.
- Business calendar dates, including trade, allotment, redemption, listing, and payment dates, use `DATE`.
- Preserve the security no-op rule: identical incoming scalar business values do not update its row or `updated_at`.
- Preserve first-recorded timestamps when duplicate collection entries are skipped. These timestamps record first persistence, not a claim that the source business event happened then.
- Canonical/job/attempt timestamps and complete source lineage remain separate from the business dates.

### 17.5 Agreed canonical storage and references

Agreed 2026-10-02: complete canonical output is stored in S3, not PostgreSQL. Original source files remain in S3.

- Rejected canonical records only (CSV rows with disposition `QUARANTINED_INVALID` or `QUARANTINED_SUPERSEDED`; JSON fields, entries, sections, or files that fail validation) are stored in PostgreSQL in `data_processing`, with their raw selected values, location, and errors. They back the error-review API. For CSV (implemented in PR 26b), each quarantined row is one `rejected_records` row holding its full canonical line, and each of its issues is one `validation_issues` row: the field errors in field order, then the row errors, numbered from 1 in file order within the run; a field issue keeps the field's raw value as a JSON string. Both are written in batches of 500 rows. Implementation choice (2026-10-05, PR 35b): for JSON, each rejected part is one `rejected_records` row located by `json_path` (disposition `FILE_SKIPPED`, `SECTION_REJECTED`, `FIELD_REJECTED`, `ENTRY_FIELDS_REJECTED`, `ENTRY_SKIPPED`, or `VALUE_IGNORED` for a valid value a stage-2 rule ignored, such as coverage beside `Unsecured`), holding that part's canonical evidence. Each issue is one `validation_issues` row with field, JSONPath, raw value with its JSON type, and action taken, numbered from 1 in manifest file order, then within a file: sections, scalars, entries, ignored values. A missing value has no `raw_value`; an object or array is kept whole as JSON (review finding AJ-1), and a section of the wrong kind has none, as its error names the expected and actual kinds. An explicit `null` never produces an issue, as it means no update. A request's JSON files are bounded in size, so all its rejections are written in one batch.
- An accepted CSV row with a field whose invalid value was ignored (section 5.2) has no `rejected_records` row: the row itself is published. Each of its ignored fields' errors is one `validation_issues` row with no `rejected_record_id`, its field and raw value, and the action taken `Ignored the invalid value; the rest of the row was accepted.`, numbered in file order with the other issues (decision 0004).
- The complete canonical output of each processing run — accepted and rejected records alike — is written to S3 as an immutable file per run. Accepted canonical records are not stored in PostgreSQL.
- Business rows reference their origin by ingestion request and location (source filename plus CSV record number or JSONPath) rather than by a database foreign key to a canonical record. The security's `field_sources` JSONB (API-internal, not exposed) uses the same reference form per field. Identical incoming values leave the value and its reference unchanged; skipped duplicate collection entries keep their original reference.
- Duplicate-ISIN winner selection and JSON scalar precedence are computed during the run from the in-flight canonical records, not from persisted database rows.

Agreed canonical file location: the processing service owns a dedicated S3 bucket, created by its persistent Terraform root so it survives application teardown like the database. It is separate from the fetch-service artifact bucket, whose objects expire after 30 days. Each run writes one immutable JSON Lines object, `canonical/{jobId}/attempt-{n}/canonical.jsonl`, one canonical record per line. A business row's origin reference `(jobId, sourceFile, recordNumber | jsonPath)` is sufficient to locate its line. The object key is recorded on the processing run and is never exposed by public APIs. Implementation choice (2026-10-05, PR 35b): a JSON request's canonical file has one line per listed file, in manifest order, carrying the run, the source object, the contract versions, and either the file's error (`status: SKIPPED`) or its scalars, entries, structure issues, warnings and ignored values (`status: READ`). A value as read keeps its JSON type, an object or array whole; `rawKind` names the kind.

Agreed `data_processing` tables:

| Table | One row is |
|---|---|
| `ingestion_requests` | One accepted submission (the API "processing job"): idempotency key, dataset URN, pinned contract versions, status, counts |
| `processing_runs` | One processing attempt, including the S3 key of its canonical file |
| `source_files` | One file listed in the request's manifest, with checksum and size |
| `rejected_records` | One rejected CSV row or JSON value/entry/section/file, with raw selected values and location |
| `validation_issues` | One reviewable error returned by the error-review API |
| `outbox_events` | One event durably recorded for delivery to SQS |

`source_files` and `processing_runs` belong to an ingestion request; `rejected_records` and `validation_issues` belong to a processing run. There is no `canonical_records` table.

There is no `security_enrichment_requests` table. Initial details-fetch event intent and delivery are represented through the outbox; resulting JSON processing uses the existing ingestion records.

## 18. Persistent infrastructure lifecycle

Agreed: destroying application infrastructure does not delete the PostgreSQL database or its data. Use separate Terraform roots/states for persistent infrastructure and disposable application infrastructure. The standard application-destroy GitHub Actions workflow targets only the disposable root.

The persistent lifecycle includes RDS and dependencies whose removal would break or compromise preservation, such as database networking, credentials, and any database encryption key. Exact resource placement will be established during infrastructure design. Application deployments consume persistent outputs rather than assume ownership of these resources.

Proposed safeguards are RDS deletion protection and Terraform `prevent_destroy` on critical persistent resources. These supplement lifecycle separation; snapshots are not a substitute for retaining the agreed live database. Any eventual database teardown requires a separate explicit operation and policy, not the standard application-destroy action. Backups are agreed in section 21.1.

The externally owned security-details queue and upstream S3 source storage also remain outside the application Terraform destroy lifecycle. The internal processing queue is owned by the application Terraform (section 21). Accepted jobs are durable in PostgreSQL; after a teardown and redeploy, the sweeper re-dispatches undelivered or unfinished jobs from the outbox and job state.

## 19. Fetch-service contract alignment

Reviewed local references on 2026-09-27:

- [Fetch-service LLD](https://github.com/maverickuser/data-fetch-service/blob/main/docs/specs/data-puller-service-lld.md), section 11, defines the manifest and `POST /v1/event-ingestions` contract.
- [Fetch-service implementation plan](https://github.com/maverickuser/data-fetch-service/blob/main/docs/plans/data-fetch-service-implementation-plan.md), PR 06, implements complete-event manifests; PR 07 implements processor delivery and durable HTTP-202 acceptance.

Agreed integration: manifest-based admission replaces direct object/prefix submission. The fetch-service documents already specify that mechanism. A subsequent shared-contract clarification requires BSE manifest `inputs.exchangeName` and `inputs.tradeDate`; this is recorded in both local LLDs and the fetch-service implementation plan. The design review completed on 2026-10-02.

The upstream manifest is a CloudEvent carrying `specversion`, `id`, `source`, `type`, `dataschema`, `time`, `subject`, `datacontenttype`, and `data`. The `type` is `com.bondplatform.dataset.manifest.v1`; `dataschema` is the single dataset contract URN used to select the processor-owned YAML contract. The `data` object carries `schema_version`, `event_type`, `event_id`, `run_id`, `inputs`, `config_revision`, `dataset_fingerprint`, and `files[]`. Each file entry carries `job_id`, `bucket`, `key`, `format`, `sha256`, `size_bytes`, and `source_url`; it never carries a processing contract identifier. The manifest contains the full upstream job set, not just changed files. BSE includes only the extracted CSV, not its ZIP or unselected CSV members. NSDL currently emits six JSON files, including a redemptions response beyond the five user-selected source samples.

Do not use `source_url` to download anything in the processor; it is provenance metadata. Read the explicitly listed S3 objects under the agreed storage allowlist. Manifest fields do not authorize arbitrary code execution or remote rule loading. The v1 contract selector is `dataschema`; `job_id` preserves provenance and never limits extraction of configured JSON paths. Agreed (2026-10-02): the sixth NSDL file (`{isin}_redemptions.json`) was not mapped in v1 to v4: those contracts select no paths from it; it is still listed in the manifest, checksum-verified, parsed, counted in `filesListed`/`filesProcessed`, and retained in S3, but contributes no business data and raises no error for having no selected fields. Since v5 (decision 0022) its redemption type, defaulted redemption and call and put option texts are selected (section 13.2). A redemptions file that holds an NSDL error body (`status` and `message` only; 2 of the 808 profiled sets) has none of those paths, so it updates nothing and raises no error.

Agreed checksum handling: verify each listed object's `sha256` (and `size_bytes`) against the manifest before parsing it. A mismatch is a content error with code `CHECKSUM_MISMATCH` and is never automatically retried, because listed objects are immutable. For a CSV manifest the single file's mismatch makes the job `FAILED` with no business-data changes. For a JSON manifest only the mismatching file is skipped, exactly as for malformed JSON; the remaining listed files are processed and the job ends `COMPLETED_WITH_ERRORS` (or `FAILED` when no usable selected data remains). Implementation choice (2026-10-05, PR 35d): the skipped file's error code is `CHECKSUM_MISMATCH`, stored like any other file error. Correction requires a new fetch-service run and submission.

Manifest problems (agreed 2026-10-03): a manifest that is not a well-formed manifest event, lists no file, lists the same object twice, lists files of another format than the dataset's source contract reads, or lists more than one CSV fails the job with `INVALID_MANIFEST`. A manifest whose `dataschema`, `subject`, `data.event_type`, `data.event_id`, `data.run_id`, `data.inputs`, or `data.dataset_fingerprint` differs from the accepted submission also fails with `INVALID_MANIFEST`, its detail naming the fields that differ; the two events' own `id` and `time` are not compared. Listed sizes over the section 1 limits fail with `SOURCE_TOO_LARGE`. None of these is retried. Only the buckets configured as source buckets are read; a manifest naming another bucket is `INVALID_MANIFEST`. A storage error that may pass (throttling, a server error, a timeout) fails the attempt with `SOURCE_UNAVAILABLE`, which is retried; S3 answers 403 for a missing key when listing is not allowed, so 403 is treated as `SOURCE_NOT_FOUND`; the price is that an IAM misconfiguration fails jobs instead of retrying them. S3 client errors that pass on their own (an expiring credential, clock skew, a request timeout) are `SOURCE_UNAVAILABLE`. A file's `sha256` is accepted as 64 hex digits with or without a `sha256:` prefix: the fetch service's code writes plain hex while its LLD examples show the prefix.

Compatibility questions closed 2026-10-02: shared-network layout is in section 21.2; upstream 30-day expiry is handled by the processor's own canonical bucket (section 17.5) and `SOURCE_NOT_FOUND` (section 21). Within those 30 days a stored manifest can be processed again under newer contracts by the reprocess command (section 25, decision 0026), which reads it with the worker's existing grant.

The fetch service stops at durable HTTP 202 and does not need to poll. Processor status/error APIs remain for independent review. These two service completion boundaries must remain distinct.

## 20. Read APIs

Agreed v1 read surface (2026-10-02). All endpoints are public, unauthenticated, read-only `GET` operations on `processing.kagent.app`; none accepts S3 locations or changes data.

| Endpoint | Returns |
|---|---|
| `GET /v1/processing-jobs/{jobId}` | Job status, counts, total error count, and the first five errors (section 16) |
| `GET /v1/processing-jobs/{jobId}/errors` | All final-attempt errors, 50 per page with cursor pagination and an optional `isin` filter (section 16) |
| `GET /v1/securities` | Every known ISIN in ascending order, 50 per page with cursor pagination (section 20.4) |
| `GET /v1/securities/{isin}` | One combined security view: scalar details, current ratings and rating history, listings, cash-flow schedule, and collateral assets |
| `GET /v1/securities/{isin}/daily-market-summaries` | Daily market summaries for one ISIN, with optional `fromDate` and `toDate` |
| `GET /v1/metrics` | Security counts as they are now: all ISINs and those missing details, cash flows, current ratings, coupon rate, or collateral status (section 20.5) |
| `GET /v1/screener/bonds` | Screener rows for the bond screener webapp: filtered, sorted, 50 per page with cursor pagination, or one row per issuer, with the data's age (sections 20.6, 20.7) and each row's yield to maturity, sortable (decision 0020) |
| `GET /v1/screener/facets` | Screener counts for the same filters: per-chip counts with all other filters applied, coupon and maturity histograms, totals, with the data's age (sections 20.6, 20.8) |
| `GET /v1/screener/bonds/{isin}` | One screener bond's details: its row, issue date, security cover, collateral assets, trading volumes beside its issuer's, and its future payments worked out for a number of bonds (section 20.12, decision 0014), with its outstanding face value, what that number of bonds costs and returns, its price's age and a thin-trading flag (decision 0016), and its yield record for the last trade date (decision 0020), and its names, issuer, issue, tax, guarantee and redemption terms (decision 0024) |
| `GET /v1/screener/bonds/{isin}/volumes` | A screener bond's or its issuer's traded volume in day, week or month bars, with each bar's height, the usual range (section 20.13, decision 0015) and the window's liquidity statistics (decision 0016) |
| `GET /v1/screener/bonds/{isin}/position` | A screener bond's position in the list for the same filters and sort, the list's total, and the previous and next bonds, for the site's Previous and Next (section 20.14, decision 0025) |

The first two screener endpoints were added by decision 0011 (2026-11-28) for the [bond screener webapp](bond-screener-webapp-hld.md), and the [bond-screener-webapp plan](../plans/completed/bond-screener-webapp.md) built them (completed 2026-12-06); the bond details (decision 0014) and volume series (decision 0015) routes followed. All four are deployed; [implementation-status.md](../plans/implementation-status.md) records the latest deploy. The screener endpoints answer only requests that carry the CloudFront origin secret, which the webapp's distribution adds; any other request gets `403` before any other work (section 20.10).

Decision 0016 (2026-12-18, read OpenAPI 1.5.0) adds values derived at read time to the four screener responses: the data's age on the list and facets, and on one bond's details and volume series the values of [screener-derived-values-hld.md](screener-derived-values-hld.md). Task D-2 of the [completed plan](../plans/completed/screener-derived-values.md) built them and read OpenAPI 1.5.0 (#127, 155ea8a, deployed 2026-12-19), and [implementation-status.md](../plans/implementation-status.md) records what is built and deployed.

Decision 0020 (approved at G2 2026-12-21, read OpenAPI 1.8.0) adds the stored yield of section 24 to the list rows (`ytm`, and `sort=ytm`) and to one bond's details (`yieldToMaturity`); the [bond-yield HLD](bond-yield-hld.md) is the cross-repository design. 1.8.0 is written whole by the PR that serves it, task D-4b of the [plan](../plans/completed/bond-yield.md), after task D-4a had added the read plumbing without changing a response; the routes answer 1.8.0 from that merge.

Decisions 0024 and 0025 (2026-12-20, read OpenAPI 1.9.0, plan [bond-page-data](../plans/active/bond-page-data.md)) add the bond page fields, the industry filter and facet, search over bond names, and the position route.

Separate per-collection endpoints for ratings, listings, and cash flows are not part of v1. `GET /v1/securities/{isin}` does not carry the fields of decision 0022 nor the guarantees, so no read outside the screener's withholding rule (section 20.12) can send a guarantor's name. Change (2026-10-11): `GET /v1/daily-market-summaries?tradeDate=` was removed and replaced by `GET /v1/securities`, the list of known ISINs; summaries are read per ISIN only. Path and query ISINs are trimmed and uppercased before lookup.

### 20.1 Security response

Agreed shape of `GET /v1/securities/{isin}`:

```json
{
  "isin": "INE831R08076",
  "issuerName": "ADITYA BIRLA HOUSING FINANCE LIMITED",
  "issuerOwnershipType": "Non PSU",
  "instrumentType": "Debentures",
  "allotmentDate": "2019-06-10",
  "redemptionDate": "2029-06-08",
  "originalFaceValue": 1000000,
  "couponRate": { "value": 8.94, "unit": "PERCENT" },
  "couponType": "Simple",
  "listingStatus": "Listed",
  "collateralStatus": "Unsecured",
  "assetCoverageBasis": null,
  "assetCoverage": null,
  "collateralAssets": [],
  "currentRatings": [
    { "ratingAgencyName": "INDIA RATING AND RESEARCH PVT. LTD", "rating": "AAA", "outlook": "Stable",
      "ratingAction": "Reaffirm", "ratingDate": "2019-02-15", "ratingChangeDate": null,
      "verificationDate": null, "firstRecordedAt": "2026-09-27T14:31:02Z" }
  ],
  "ratingHistory": [],
  "listings": [
    { "exchangeName": "NSE", "listingDate": "2019-06-14", "firstRecordedAt": "2026-09-27T14:31:02Z" }
  ],
  "cashFlows": [
    { "eventType": "Interest", "recordDate": "2027-05-24", "dueDate": "2027-06-08",
      "amountPayable": 89400.00, "paymentDate": null, "newFaceValue": null, "firstRecordedAt": "2026-09-27T14:31:02Z" }
  ],
  "createdAt": "2026-09-21T15:00:00Z",
  "updatedAt": "2026-09-27T14:31:02Z"
}
```

- Every property is always present; a scalar without a value is `null` and an empty collection is `[]`. `couponRate` and `assetCoverage` are `null` as a whole when no value exists.
- `currentRatings` holds one entry per agency chosen by the section 13.6 rule; `ratingHistory` holds every other rating observation (including `EARLIER`-category rows), newest `ratingDate` first. `collateralAssets` follows section 15.2. Implementation choice (2026-10-05, PR 38): a dated observation beats an undated one; agencies match by exact name, and observations without one form their own group, listed last. `currentRatings` is ordered by agency name, `ratingHistory` by rating date, newest first, then most recently recorded, undated last; listings by listing date and cash flows by due date, undated last, then by recording time; collateral assets by recording time. `collateralAssets` is empty only while the status is `Unsecured` in any letter case (AH-2); a security with no status shows its assets.
- An ISIN-only security created by a trade returns the same shape with nulls and empty collections.
- An unknown ISIN returns `404` as RFC 9457 `application/problem+json`.
- The internal `fieldSources` map, canonical record identifiers, and S3 lineage are not exposed.
- Decimals are JSON numbers serialized exactly; dates are ISO `YYYY-MM-DD`; timestamps are UTC RFC 3339.

### 20.2 Daily market summary responses

Agreed. The daily-market-summary endpoint returns `{ "items": [...], "nextToken": null }` where each item is:

```json
{
  "isin": "INE0KH208019",
  "tradeDate": "2026-01-01",
  "exchangeName": "BSE",
  "securityCode": "976009",
  "openPrice": 114200.00,
  "highPrice": 114200.00,
  "lowPrice": 114200.00,
  "closePrice": 114200.00,
  "tradedVolume": 14,
  "numberOfTrades": 1,
  "turnover": 1598800.00,
  "faceValue": 100000.00,
  "createdAt": "2026-01-01T15:00:00Z",
  "updatedAt": "2026-01-01T15:00:00Z"
}
```

- `GET /v1/securities/{isin}/daily-market-summaries`: ordered by `tradeDate` descending then `exchangeName`; 50 per page; optional inclusive `fromDate` and `toDate` (ISO dates). Without either, the most recent 50 are returned and paging continues backwards. Unknown ISIN returns `404`; a known ISIN with no matching summaries returns `200` with empty `items`.
- Pagination uses the same opaque cursor convention as the error list: `pageToken` request parameter, `nextToken` in the response, `null` on the last page. Implementation choice (2026-10-05, PR 39a): the token is bound to the ISIN and both dates and pages by key (trade date and exchange name), so a summary written between pages neither repeats nor shifts later ones. A blank or control-character path ISIN names no security (`404`), as for the security view.
- A malformed date, `fromDate` after `toDate`, or an invalid `pageToken` returns `400` as `application/problem+json`.

### 20.3 Job status response

Agreed shape of `GET /v1/processing-jobs/{jobId}`. The outer shape is common; `counts` depends on the dataset.

```json
{
  "jobId": "job-123",
  "dataset": "urn:bond-platform:dataset:bse-debt-trades",
  "status": "COMPLETED_WITH_ERRORS",
  "subject": "exchange/BSE/trade-date/2026-01-01",
  "attemptCount": 2,
  "submittedAt": "2026-01-01T14:30:00Z",
  "startedAt": "2026-01-01T14:30:05Z",
  "completedAt": "2026-01-01T14:30:20Z",
  "counts": {
    "sourceRecords": 100,
    "acceptedRows": 95,
    "invalidRows": 3,
    "supersededRows": 2
  },
  "errorCount": 5,
  "errors": [],
  "hasMoreErrors": false,
  "errorsUrl": "/v1/processing-jobs/job-123/errors"
}
```

`urn:bond-platform:dataset:bse-icdm-trades` jobs (decision 0027, section 26.1) have the same four CSV counts, from the same CSV rules; an accepted row whose ISIN has no security is counted in `acceptedRows` and logged as `untracked` (section 26.8), not counted here, so the read schema does not change (`JobCounts` gains the URN with these four names in task D-1b).

For `urn:bond-platform:dataset:nsdl-security` jobs `counts` is:

```json
{
  "filesListed": 6,
  "filesProcessed": 5,
  "filesSkipped": 1,
  "scalarFieldsChanged": 4,
  "collectionEntriesAppended": 12,
  "fieldsRejected": 2
}
```

- `errors` carries the section 16 preview (at most five); the example array is abbreviated.
- `sourceRecords` counts CSV data records, excluding the header, skipped blank lines and footer records (section 5.1); for a completely evaluated file `acceptedRows + invalidRows + supersededRows = sourceRecords`.
- Superseded duplicate rows are reviewable errors (`DUPLICATE_ISIN_SUPERSEDED`) and are included in `errorCount`.
- While a job is `QUEUED`, `PROCESSING`, or `RETRY_PENDING`, `counts` and `completedAt` are `null`, `errorCount` is `0`, and `errors` is empty. `startedAt` is `null` until the first attempt starts.
- A `FAILED` job that could not be completely evaluated reports the counts it has and `null` for those it cannot determine. Implementation choice (2026-10-05, PR 36): a job that failed before storing any counts shows every count of its dataset as `null`.
- An unknown job ID returns `404` as `application/problem+json`.

### 20.4 ISIN list response

Agreed (2026-10-11). `GET /v1/securities` returns every ISIN in `securities_data.securities`, ISIN-only securities included, as plain strings:

```json
{
  "items": ["INE0KH208019", "INE831R08076"],
  "nextToken": null
}
```

- Ordered by `isin` ascending; 50 per page; no filters. No securities returns `200` with empty `items`.
- Pagination uses the same opaque cursor convention as the other lists. The token holds the last ISIN shown and pages by key, so a security inserted between pages neither repeats nor shifts later ones; one inserted before the cursor is not shown in that pass.
- A changed `pageToken`, or one issued by another list, returns `400` as `application/problem+json`.

### 20.5 Metrics response

Agreed (2026-10-13, decision 0006). `GET /v1/metrics` returns six counts of securities as they are now. Every count includes ISIN-only securities. No history and no `asOf` parameter.

```json
{
  "securitiesCount": 612,
  "securitiesCountWithoutDetails": 18,
  "securitiesCountWithoutCashFlows": 140,
  "securitiesCountWithoutCurrentRatings": 95,
  "securitiesCountWithoutCouponRate": 71,
  "securitiesCountWithoutCollateralStatus": 40
}
```

| Field | Counts ISINs where |
|---|---|
| `securitiesCount` | the ISIN is known, whatever else is stored |
| `securitiesCountWithoutDetails` | the 14 detail fields of section 15.3 (12 before decision 0010; the fields of decision 0022 are not detail fields) are null (a coupon rate from either source is a detail), and there is no cash flow, listing, rating, or collateral asset; daily market summaries are not details |
| `securitiesCountWithoutCashFlows` | there is no cash flow |
| `securitiesCountWithoutCurrentRatings` | there is no rating with source category `CURRENT`; earlier ratings do not count |
| `securitiesCountWithoutCouponRate` | there is no coupon rate from any source |
| `securitiesCountWithoutCollateralStatus` | there is no collateral status |

One statement computes all six over `securities`, so they describe one moment. It finds once per security which collections it has, each by a lookup on an existing collection index that starts with `isin`. Responses carry `Cache-Control: max-age=60, public`, since each one reads every security. The list of detail fields is fixed in the query: a detail column added to section 15.3 must be added there too, unless its decision says it is not a detail, as decision 0022 does for its fields (requirement `bond-page-data`: nothing new counts toward these metrics or the missing-detail requests of section 14.4).

### 20.6 Screener: universe and derived attributes

Agreed (2026-11-28, decision 0011, revised at G2 review the same day). Every screener row is derived from the tables of section 22.1. The only value a job stores for it is the yield record of section 24 (decision 0020), which the copy reads as stored; nothing else is stored or refreshed by a job: each read-function execution environment holds an in-memory copy of all rows, reloaded from the database when it is older than 60 minutes (section 20.9). The copy fixes two dates at the moment it is loaded:

- **Anchor date** (`latestTradeDate` in responses): the latest `trade_date` of any daily market summary with `exchange_name = 'BSE'`. With no BSE summary at all, the anchor is `null`, the universe is empty, and both endpoints answer `200` with no rows and zero counts.
- **As-of date** (`asOfDate`): today's date in `Asia/Kolkata`, read from the injected clock when the copy is loaded. All "today" rules use it, so every response from one copy agrees; it may lag the calendar date by up to the copy's 60-minute lifetime.

**Freshness (agreed reading of "use what is present", G2 review).** A response reflects the data committed when its copy was loaded, at most 60 minutes earlier, and may then be served by CloudFront's shared cache for up to 60 seconds more: up to about 61 minutes in all. The owner chose one hour because prices change once a day (the BSE bhavcopy, Monday to Friday around 20:00 IST) and NSDL details arrive gradually. No job and no table is involved. The as-of date is the copy's, so for up to an hour after midnight IST a copy can still apply the previous day's "today" (matured, maturity ranges, interest windows) until it is reloaded.

**Universe.** A security is a screener row only if it has a BSE daily market summary with a trade date in the window `(anchor − 12 months, anchor]`. Every filter, sort, count and histogram applies to the universe only. ISIN-only securities that traded are included and show "not known" values.

**Matured.** A row is matured when its `redemption_date` is before the as-of date. Matured rows are excluded unless `includeMatured=true`. A row without a redemption date is never matured.

**Latest trade.** The row's latest BSE summary (highest `trade_date`):

| Field shown | Taken from that summary |
|---|---|
| Price | `close_price` |
| Face value, shown next to the price | `face_value` |
| Last-day volume | `traded_volume` |
| BSE scrip code | `security_code` |
| BSE short name (decision 0024) | `security_short_name` |
| Last price date | `trade_date` |

A null stored value stays null; no earlier summary fills it.

**Price convention (assumption, owner decision at G3 review, 2026-11-28).** `close_price` is the rupee price of one bond, in the same unit as `face_value`. No production scan and no runtime guard check it. Its basis:

- The bhavcopy contract maps `Close Price` and `FACE VALUE` as plain decimals of the same row, with no unit conversion ([`bse-debt-bhavcopy-csv-v3.yaml`](../../contracts/bse-debt-bhavcopy-csv-v3.yaml), lines 31 and 35).
- In the BSE fixture [`BSE_fgroup01012026.csv`](../../src/test/resources/fixtures/bse/BSE_fgroup01012026.csv), all 6 rows with a close price have it near their face value: about 1,000 for face value 1,000, and about 100 for face value 100.

The face-value-100 rows cannot tell a per-bond price from a per-₹100 one. If production data later shows prices quoted per ₹100 of a larger face value, a normalisation rule and its decision record come first; until then the price is shown and sorted as stored.

**Traded volume.** For each period `P` of `1D` (1 day), `1W` (7 days) and `1M` to `12M` (1 to 12 calendar months), the copy holds the sum of `traded_volume` over the row's BSE summaries with `trade_date` in `(anchor − P, anchor]`. Null volumes add nothing. A row with no summary in the window has `0`. The unit is bond units, as stored, and each sum is a `BigInteger`.

**Agency ratings.** For each agency of a security, its current rating is chosen by the rule of section 13.6 (and the PR 38 refinement in section 20.1). Every agency's current rating is in the row's `ratings` list, with its own notch, grade and agency group.

**Notch and grade.** The notch is read from a rating's text:

1. Normalise it to Unicode NFC, then uppercase it. If it contains `WITHDRAWN` or `SUSPENDED`, there is no notch.
2. Replace every `(…)` and `[…]` segment, such as `(CE)`, `(SO)`, `(STABLE)` or `[ICRA]`, with a single space, in one left-to-right pass that tracks nesting (so the time is linear): a closed segment, nested ones included, becomes one space; an unclosed bracket is left in place; a closing bracket that does not match the innermost open bracket (or has none) is left in place and clears all open brackets, so no segment spans it. So `AA()+` gives `AA`, `[(AA]` gives `AA`, and `A(CE)A` reads as `A A` (notch `A`), never as `AA`.
3. Read the hyphens and minus signs U+2010, U+2011, U+2012, U+2013, U+2212, U+FE63 and U+FF0D as `-`, and the plus signs U+FE62 and U+FF0B as `+`. The em dash U+2014 and the horizontal bar U+2015 are not read as `-`, so they bound a token. So `A–` gives `A-`, `BBB－` gives `BBB-`, and `AA—Stable` gives `AA`.
4. Read a split `N/A` or `N.A.` standing as a whole token anywhere (`N`, optional spaces, `.` or `/`, optional spaces, `A`, an optional `.`) as the token `NA`, which is no notch. It is preceded by the start or a character other than a letter, combining mark, digit, `+` or `-`, and followed by the end or a character other than a letter, combining mark or digit; a following `+` or `-` stays and joins the token, so `N/A+` and `CRISIL N/A+` read as `NA+`, which has no notch. Then, if what remains, ignoring whitespace and punctuation, is exactly `NA`, `NR` or `NOT RATED`, there is no notch. So `N/A`, `N.A`, `N. A.`, `NA`, `NR`, `Not Rated`, `CRISIL N/A` and `IND N.A.` are `UNRATED`, while the first real notch token still counts: `n/a; AA-` gives `AA-` and `N/A AA` gives `AA`.
5. The notch is the first whole token that is one of `AAA`, `AA+`, `AA`, `AA-`, `A+`, `A`, `A-`, `BBB+`, `BBB`, `BBB-`, `BB+`, `BB`, `BB-`, `B+`, `B`, `B-`, `C`, `D`. A token is bounded by start, end, or a character other than a letter, combining mark (`\p{M}`), digit, `+` or `-`. Longer alternatives are tried first.
6. No such token means no notch. Short-term scales such as `A1+` therefore have none.

Grades:

| Notches | Grade |
|---|---|
| `AAA` | `AAA` |
| `AA+`, `AA`, `AA-` | `AA` |
| `A+`, `A`, `A-` | `A` |
| `BBB+`, `BBB`, `BBB-` | `BBB` |
| `BB+` to `C` | `BELOW_BBB` |
| `D` | `DEFAULT` |
| no notch | `UNRATED` |

The rank orders the notches as listed in step 5, from `AAA` (1) to `D` (18).

**Agency group.** From an agency name, uppercased, with `-` and `_` read as spaces, every run of Unicode whitespace (no-break space included) collapsed to one space, and the ends trimmed. So ` CRISIL` (leading no-break space), `India  Ratings` and `INDIA-RATINGS` match their groups:

| Name starts with | Group |
|---|---|
| `CRISIL` | `CRISIL` |
| `ICRA` | `ICRA` |
| `INDIA RATING` | `INDIA_RATINGS` |
| `CARE` | `CARE` |
| any other name, or none | `OTHER` |

**Lead rating** (G2 review; replaces G1 assumption 1). Chosen by agency preference: `CRISIL`, then `ICRA`, then `CARE`, then `INDIA_RATINGS`, then `OTHER`.

- The lead rating comes from the most-preferred group that has a current rating with a notch.
- Ratings without a notch (withdrawn, suspended, short-term, unrecognised) are skipped, so the next group in the order is used.
- Within a group holding several notched ratings (several agencies in `OTHER`, or several names mapping to one group), the latest `rating_date` wins; a dated rating beats an undated one. Remaining ties go to the latest `first_recorded_at`, then to agency name in ascending `C` collation, with a missing name last.
- The lead rating gives the row its grade, notch and rank. Grade chips, the rating sort, the default order, and group best and worst ratings use it.
- With no notched rating the grade is `UNRATED`, the row has no rank, and it sorts after `D`.

| Agencies' current ratings | Lead | Row grade |
|---|---|---|
| `AAA`; `CRISIL AAA/Stable`; `[ICRA]AAA(Stable)` (one agency each) | that rating, notch `AAA` | `AAA` |
| `IND AA+`; `AA+(CE)`; `Provisional CARE AA+ (CE)` | notch `AA+` | `AA` |
| `CARE A-; Stable` | notch `A-` | `A` |
| `BWR BBB` (group `OTHER`) | notch `BBB` | `BBB` |
| `CARE BB+; ISSUER NOT COOPERATING`; `IND C` | notch `BB+`; `C` | `BELOW_BBB` |
| `CARE D`; `IND D (ISSUER NOT COOPERATING)` | notch `D` | `DEFAULT` |
| CRISIL `AA+` and ICRA `A` | CRISIL `AA+` (preferred agency) | `AA` |
| ICRA `D` and CRISIL `AAA` | CRISIL `AAA` | `AAA`, and a recorded default (ICRA's `D`): tagged "Default on record" and hidden by `hideDefaults` |
| CRISIL `AA (Suspended)` and ICRA `A+` | ICRA `A+` (CRISIL has no notch) | `A` |
| CARE `A` and India Ratings `AA` | CARE `A` | `A` |
| BWR `BBB` dated 2025-01-10 and ACUITE `BBB+` dated 2025-06-01 (both `OTHER`) | ACUITE `BBB+` (later date) | `BBB` |
| Only `WITHDRAWN`, `CRISIL AA (Suspended)`, `CARE A1+`, blank, or no rating | none | `UNRATED` |

**Rated by.** The row's rated-by set is the set of agency groups of its current ratings that have a notch. It drives the `ratingAgency` filter and facet (sections 20.7, 20.8). An `UNRATED` row has an empty set.

**Default on record** (G2 review). A row is a recorded default (`defaultOnRecord`) when **any** of its agencies' current ratings has notch `D`, whatever the lead rating is (G1: a recorded payment default is a current rating of D). `hideDefaults=true` excludes such rows. The webapp shows a "Default on record" tag on them, and the row detail names each agency whose current rating is D (from `ratings`). The lead grade `DEFAULT` (grade chips, sort) still means only that the lead rating is D, so every lead-`DEFAULT` row is a recorded default, but not the other way round.

**Credit enhanced** (decision 0013). A row is credit enhanced (`creditEnhanced`) when **any** of its agencies' current ratings, with or without a notch, contains `(CE)` or `(SO)` in any letter case, with any whitespace inside the brackets (`CRISIL AA (CE)`, `IND AAA(SO)`, `CARE A (CE); Withdrawn`). Indian agencies use these suffixes for a rating that rests on a guarantee or another credit enhancement, or on a structured obligation. The mark is read from the stored rating text only; the guarantees stored since decision 0022 (section 15.8) do not change it. `creditEnhanced=true` keeps only such rows.

**Issuer type.** From `issuer_ownership_type`, trimmed (G1 assumption 2). Whether the issuer's shares are listed is a separate value, derived from its CIN (below, "Tax treatment and listed shares").

| Value | Issuer type |
|---|---|
| `PSU` or `Public Sector Undertaking (PSU)`, in any letter case, with runs of whitespace read as one space (decision 0019) | `GOVERNMENT_PSU` |
| any other value | `NON_PSU` |
| null | `NOT_KNOWN` |

**Backing.** From `collateral_status`, trimmed, in any letter case.

| Value | Backing |
|---|---|
| `Secured` | `SECURED` |
| `Unsecured` | `UNSECURED` |
| anything else, or null | `NOT_KNOWN` |

**Repayment priority.** From `seniority_repayment`, trimmed, in any letter case.

| Value | Repayment priority |
|---|---|
| starts with `Senior` | `SENIOR` |
| starts with `Subordinat`, as in `Subordinate Tier 1` or `Subordinated` | `SUBORDINATED` |
| anything else, or null | `NOT_KNOWN` |

**Interest frequency.** The interest dates are the distinct `due_date`s of the row's `security_cash_flows` entries that meet all of these: from either source category, an `event_type` that is `INTEREST` after trimming and uppercasing, and a `due_date` that is set.

1. `AT_MATURITY` when the whole schedule has exactly one distinct interest date and it equals `redemption_date`.
2. Otherwise take up to 5 distinct dates nearest the as-of date: the latest date on or before the as-of date (if any) and the dates after it, in ascending order. When these reach the end of the schedule (their last date is the schedule's last date) and that last date is after the as-of date, take the schedule's last 5 dates instead, which contain them. A row whose interest dates all fall on or before the as-of date (an ended schedule, or none left before redemption) keeps the dates from the as-of date, so it is `OTHER` with its one date, as on its redemption day. A matured row takes its last 5 dates (decision 0012).
3. Fewer than 2 dates: `OTHER`.
4. Otherwise classify each gap in days between consecutive dates. The majority class of a list of gaps is the class of strictly more than half of them, unclassified gaps counted; with no gaps, or no such class, it is `OTHER`.
5. **Short final period.** When the dates end on `redemption_date` and the final gap is shorter than the window of the majority class of the other gaps (below its lower bound), the frequency is that class. The final gap is then a stub, a shortened last period before redemption, as in a monthly bond paying on the 1st and redeemed on the 14th.
6. Otherwise the frequency is the majority class of all the gaps.

The stub is set aside only when it is shorter than the other gaps' class. A long final period (45 days after monthly gaps) stays in the majority rule, and a schedule whose other gaps have no majority class stays `OTHER`. A final gap that happens to fit a shorter class's window (30 days after quarterly gaps) is still a stub of the longer class.

The look-back reads up to 4 gaps before the end, so it can also see an older pattern: a short first period (2026-02-19, 2026-03-31, 2026-06-30 as of 2026-05-01: gaps 40 and 91) is `OTHER`, and a late change from monthly to one quarterly period before redemption is `MONTHLY`.

The stub rule needs the final interest date to equal `redemption_date` exactly. A final interest date moved to the next business day while the redemption date is not (or the reverse) does not qualify, and the row falls back to the majority rule (tech debt).

| Dates (redemption last) | Gaps | Frequency |
|---|---|---|
| As of 2026-12-13, the dates from as-of 2026-12-01, 2026-12-14 reach the end, so the last 5: 2026-09-01, 2026-10-01, 2026-11-01, 2026-12-01, 2026-12-14 | 30, 31, 30, 13 | `MONTHLY` |
| 2026-10-01, 2026-11-01, 2026-11-14 | 31, 13 | `MONTHLY` |
| 2026-03-31, 2026-06-30, 2026-07-20 | 91, 20 | `QUARTERLY` |
| 2026-10-01, 2026-11-01, 2026-12-16 | 31, 45 | `OTHER` |
| 2026-01-15, 2026-03-15, 2026-05-15, 2026-05-20 | 59, 61, 5 | `OTHER` |
| 2026-12-01, 2026-12-14 (the whole schedule) | 13 | `OTHER` |

| Gap in days | Class |
|---|---|
| 25–35 | `MONTHLY` |
| 85–97 | `QUARTERLY` |
| 175–190 | `HALF_YEARLY` |
| 355–375 | `YEARLY` |
| anything else | unclassified |

The windows absorb due dates moved to the next business day. `OTHER` is shown as "Other / not known"; nothing else is guessed.

**Structure.** The first rule that applies, in this order:

1. `ZERO_COUPON` when the coupon rate is `0`.
2. `PART_REPAYMENT` when the security has a cash flow whose `event_type`, trimmed and uppercased, is `PARTIAL REDEMPTION`, from either source category and due on any date.
3. `NOT_KNOWN` when there is no coupon rate.
4. Otherwise `REGULAR`.

**Coupon and income.** The coupon is `coupon_rate_value` (section 15.3, either source). Income per ₹1 lakh face value a year is the coupon multiplied by 1,000, exactly, with no rounding: a percentage of ₹1,00,000 of face value.

- It is null without a coupon.
- It is null for `PART_REPAYMENT` rows, whose face value falls during their life and whose outstanding principal has no source.

The structure reads both NSDL lists and every date, while one bond's outstanding face value (section 20.12, decision 0016) follows only the `SCHEDULE` list up to the as-of date. They can therefore differ without contradicting each other: a `PART_REPAYMENT` bond whose first partial redemption is still to come, or whose partial redemptions are recorded only in the `INTEREST` list, takes its outstanding face value from the next rule of section 20.12, normally its original face value. Neither value changes the other, and the copy load is unchanged.

**Data age** (decision 0016). The age of a date is the number of whole calendar days from it to the as-of date (`ChronoUnit.DAYS`, both dates in `Asia/Kolkata` as stored), or 0 when the date is after the as-of date, so it is never negative. A date is stale when its age is more than 7 days, the rule the webapp's banner applied in the browser before decision 0016 (its AC-14). `DataAge.of(date, asOfDate)` gives both, or nothing for a missing date. The list and facets give the age of the copy's anchor date (sections 20.7, 20.8); one bond's details give the age of its last trade date (section 20.12). An age changes only when a copy is loaded, so the edge's 60-second cache never holds a wrong one for longer than the copy itself.

**Years to maturity.** A maturity bound of `y` years (a multiple of 0.25) is the as-of date plus `12·y` calendar months, which is a whole number of months. Years are never computed as a fraction of days.

**Time to maturity** (decision 0017). `timeToMaturity` (`TimeToMaturity`) is the time from the as-of date to `redemptionDate` as `value` and `unit`: whole `DAYS` when fewer than 60 (0 on the redemption date); else whole calendar `MONTHS` (`ChronoUnit.MONTHS`) when fewer than 12; else `YEARS`, the whole months divided by 12 and rounded half up to one decimal place. It is `null` without a redemption date and for a matured row. It is worked out when the response is written, from the copy's as-of date, and the webapp shows it as sent.

**Names and industry** (decision 0024). Each row also holds, as stored and trimmed: the bond name (`security_name`), the BSE short name (above), the former issuer names (`former_issuer_name_1` to `_3`, in that order, without nulls) and the industry (`industry_basic`, the finest of NSDL's four levels; `null` is "not known"). The bond name and former names are searched (section 20.7) and sent on the details (section 20.12); the BSE short name is searched and sent on every row (`bseShortName`) and on the details; the industry is filtered, counted and sent on every row. Two different short names of one bond on different days (two ISINs in the 13 Oct to 18 Dec 2026 bhavcopies) are not merged: the latest summary's is the row's.

**Tax treatment and listed shares** (decision 0024, owner answer of 2026-12-21). Each row derives two more values, both filtered, counted and sent on every row and on the details:

| Value | Rule |
|---|---|
| `taxTreatment` (`TaxTreatment`) | From `tax_free`, trimmed and with case ignored: `Yes` is `TAX_FREE`, `No` is `TAXABLE`; any other value, or none, is `NOT_KNOWN` |
| `sharesListed` (`SharesListed`) | From `issuer_cin`, trimmed and upper-cased: a CIN starting with `L` is `LISTED`, with `U` `NOT_LISTED`; any other value, or none, is `NOT_KNOWN`. Nothing else is read from the CIN (requirement default) |

Subscription dates are not a filter: they are on the details only (owner answer of 2026-12-21).

**Not derived (v1).** The screener responses have no field for any of these; the webapp leaves them out:

- NSE symbol (no source).

Industry, the issuer's listed status, tax treatment, subscription dates, the bond name and the BSE short name are sent since decision 0024: the finest industry level, the BSE short name, the tax treatment and the listed status on every row (above and section 20.7), every one of them on one bond's details (section 20.12).

**Yield to maturity** (decision 0020). A row's yield is the stored record (section 24) of its latest BSE summary, the summary that gives `lastTrade`: its XIRR and that figure's reason, read by statement 1 (section 20.9). No record yet (before the recompute of section 24.8, or a summary stored by an older release) is reason `NOT_YET_COMPUTED`. The street and VWAP yields, accrued interest and dirty price are on one bond's details only (section 20.12). The yield is the latest summary's even when that summary is old; the details carry its price date and age.

A bond's outstanding face value on the as-of date is derived for one bond's details only (section 20.12, decision 0016). List rows carry none, and the income of a `PART_REPAYMENT` row stays `null`.

**Exact numbers.** All numbers follow the exact-numbers invariant:

- Coupon, prices, face value and income are `BigDecimal` from `NUMERIC`, and volumes are `BigInteger`. Day counts (ages, market days) are whole numbers of days.
- Comparisons and histogram bins use `BigDecimal` arithmetic.
- Nothing is rounded.
- The derivations are pure domain code (`ScreenerRowBuilder`), unit-tested without a database.

### 20.7 Screener bond list

Agreed (2026-11-28, decision 0011). `GET /v1/screener/bonds`.

**Filter parameters** (shared with section 20.8). Each is optional; an absent filter does not restrict. A repeated parameter is an OR within its group; groups combine with AND.

| Parameter | Values | Matches rows where |
|---|---|---|
| `q` | Text, at most 64 characters after trimming; blank is absent. Whitespace here is Unicode whitespace (`\p{IsWhite_Space}`, no-break space included) for trimming, for blank, and for splitting words, so a value of only no-break spaces is absent, not a filter that matches everything; `ScreenerFilters` refuses a `q` that is untrimmed or has no word | Every whitespace-separated word occurs, ignoring case, in the issuer name, the ISIN, the BSE scrip code, or since decision 0024 the bond name, the BSE short name or a former issuer name (section 20.6; plain substring match, no pattern characters). Each word may occur in a different field |
| `issuer` | Repeated, at most 20 distinct values, each 1–256 characters | `issuer_name` equals one of them exactly |
| `industry`, `industryNotKnown` (decision 0024) | `industry`: repeated, at most 20 distinct values, each 1–256 characters; `industryNotKnown`: `true` or `false` (default) | One filter group: active when either is set. When active, the row's industry (section 20.6) equals one of the `industry` values exactly, or, with `industryNotKnown=true`, the row has none |
| `ratingGrade` | Repeated: `AAA`, `AA`, `A`, `BBB`, `BELOW_BBB`, `DEFAULT`, `UNRATED` | The lead rating's grade is one of them |
| `ratingAgency` | Repeated: `CRISIL`, `ICRA`, `INDIA_RATINGS`, `CARE`, `OTHER` | The row is rated by any selected agency: its rated-by set (section 20.6) contains at least one of them. So unrated rows never match, and `ratingGrade=AA&ratingAgency=ICRA` means "lead grade AA and rated by ICRA" |
| `couponMin`, `couponMax` | Decimal 0–16, a multiple of 0.25, at most two decimals; `couponMin ≤ couponMax` | Active unless the range is the whole 0–16. When active: the coupon is known, at least `couponMin`, and at most `couponMax` unless `couponMax` is 16, which has no upper bound |
| `maturityMinYears`, `maturityMaxYears` | Decimal 0–10, a multiple of 0.25, at most two decimals; min ≤ max | Active unless the range is the whole 0–10. When active: the redemption date is known, on or after as-of + min, and on or before as-of + max unless max is 10, which has no upper bound. So an active range never includes matured rows |
| `includeMatured` | `true` or `false` (default) | `false` excludes matured rows |
| `issuerType` | Repeated: `GOVERNMENT_PSU`, `NON_PSU`, `NOT_KNOWN` | The issuer type is one of them |
| `security` | Repeated: `SECURED`, `UNSECURED`, `NOT_KNOWN` | The backing is one of them |
| `seniority` | Repeated: `SENIOR`, `SUBORDINATED`, `NOT_KNOWN` | The repayment priority is one of them |
| `interestFrequency` | Repeated: `MONTHLY`, `QUARTERLY`, `HALF_YEARLY`, `YEARLY`, `AT_MATURITY`, `OTHER` | The frequency is one of them |
| `structure` | Repeated: `REGULAR`, `ZERO_COUPON`, `PART_REPAYMENT`, `NOT_KNOWN` | The structure is one of them |
| `hideDefaults` | `true` or `false` (default) | `true` excludes rows that are a recorded default: any agency's current rating has notch `D` (section 20.6), even when the lead rating is not `D` |
| `priceMin`, `priceMax` (decision 0013) | Rupees for one bond: plain digits, no sign, exponent or leading zero, at most 10 integer digits and 2 decimals; either may be sent alone; `priceMin ≤ priceMax` when both are | Active when either is sent. When active: the latest close price (`lastTrade.closePrice`, section 20.6) is known, at least `priceMin` and at most `priceMax`, both inclusive. The webapp's slider sends only the bin edges of the price histogram (section 20.8); its two boxes send any value |
| `creditEnhanced` (decision 0013) | `true` or `false` (default) | `true` keeps only credit-enhanced rows (section 20.6) |
| `taxTreatment` (decision 0024) | Repeated: `TAX_FREE`, `TAXABLE`, `NOT_KNOWN` | The tax treatment (section 20.6) is one of them |
| `sharesListed` (decision 0024) | Repeated: `LISTED`, `NOT_LISTED`, `NOT_KNOWN` | Whether the issuer's shares are listed (section 20.6) is one of them |

The webapp's presets are filters:

| Preset | Filter |
|---|---|
| "Pays monthly" | `interestFrequency=MONTHLY` |
| "Matures within 1 year" | `maturityMinYears=0&maturityMaxYears=1` |

The webapp sends parameters in canonical form (names sorted, repeated values sorted and de-duplicated), so equal queries share one CloudFront cache entry. The server accepts any order and ignores a repeated equal value.

Parsing rules (the query parser, section 20.11):

- A number is written as digits with at most two decimals: no sign, exponent, leading zero (`01`) or bare point (`1.`, `.5`), so `0.250` is refused.
- Lengths are counted in UTF-16 code units (Java's `String.length()`), as the domain types count them, so a character outside the Basic Multilingual Plane counts twice. OpenAPI's `maxLength`, which counts characters, can therefore accept a value the server refuses, never the reverse.
- A parameter that takes one value (every parameter except the nine repeated filter groups, `issuer` and `industry`) sent with two different values is `400`.
- `issuerSearch` is used as sent, not trimmed.
- An empty `pageToken` is absent: the first page.

**List parameters** (this endpoint only):

| Parameter | Values | Default |
|---|---|---|
| `sort` | `rating`, `coupon`, `maturity`, `price`, `issuer`, `volume`, `ytm` (decision 0020) | `rating` |
| `order` | `asc`, `desc` | `rating` `asc` (rank 1 first, best first), `coupon` `desc`, `maturity` `asc` (soonest), `price` `asc`, `issuer` `asc`, `volume` `desc`, `ytm` `desc` (highest first) |
| `volumePeriod` | `1D`, `1W`, `1M`, `2M` … `12M` | `1M` |
| `groupBy` | `issuer` | absent: one row per bond |
| `group` | A `groupKey` from a group row, at most 1,024 characters | absent. Only without `groupBy`: restricts the list to that group's bonds |
| `pageToken` | The previous page's `nextToken`, at most 1,024 characters; empty is absent | first page |

**Order.** Rows are ordered by the sort value in the chosen order, with unknown values last in both orders. Ties go, for `rating` only, to coupon descending with unknown coupons last, and then to ISIN ascending.

| Sort | Sort value |
|---|---|
| `rating` | the lead rating's rank |
| `coupon` | the coupon |
| `maturity` | the redemption date |
| `price` | the latest close price |
| `issuer` | the issuer name in `C` collation (code-point order) |
| `volume` | the traded volume for `volumePeriod` |
| `ytm` | `ytm.value`, only when `ytm.reason` is `null`; a row whose yield is unavailable (any reason, `OUT_OF_RANGE` included) sorts last in both orders |

With no parameters, the first page is the 50 best-rated rows (AC-1):

- `AAA` first, then `D`, then unrated last;
- higher coupon first within a notch;
- ISIN as the final tie-break.

Each sort is one Java `Comparator` over the copy's rows; nulls go last in both orders.

**Groups.** With `groupBy=issuer` the list holds one row per issuer of the matching rows. Rows without an issuer name form one group whose `issuerName` is `null`.

A group's sort value depends on the sort. Unknown values go last; ties go to issuer name ascending, with the unnamed group last.

| Sort | Group sort value |
|---|---|
| `rating` | the best lead rank of its rows |
| `coupon` | the highest coupon |
| `maturity` | the earliest redemption date |
| `price` | the lowest price |
| `issuer` | the issuer name |
| `volume` | the summed volume |
| `ytm` | the highest available `ytm.value` of its rows |

Expanding a group is a second call with `group=<groupKey>` and the same filters, sort and volume period; it pages like any list. The key is `n` for the unnamed group, and otherwise `i.` followed by the URL-safe Base64, without padding, of the issuer name's UTF-8 bytes. A key that does not decode (padded, not the one encoding of its bytes, not UTF-8, or over 1,024 characters) is `400`.

**Paging over the copy** (G2 review).

- **Pages.** 50 rows (or groups) per page.
- **Token.** The token is a `PageToken` (section 20.4). Its scope is the canonical form of every parameter except `pageToken`, hashed: the unpadded URL-safe Base64 of its SHA-256 (43 characters), so the scope adds the same length to every token whatever the filters hold. The canonical form writes every parameter by name in sorted order, with its default when absent (except `priceMin`, `priceMax` and `creditEnhanced`, written only when set, so a request without them keeps the scope it had before decision 0013 and a token issued before that release is still accepted; likewise `industry`, `industryNotKnown`, `taxTreatment` and `sharesListed`, decision 0024, written only when set, so tokens issued before that release stay valid), each set's values in allow-list order (issuer and industry names sorted), the coupon and maturity bounds without trailing zeros, and `q` as its search words the way the matcher reads them (split at Unicode whitespace, each code point folded as `regionMatches` compares ignoring case: upper case, then lower case; sorted and distinct), so requests for the same list share a scope: `q=Foo` and `q=foo`, or `q=a  b` and `q=b a`. Every value is written as its length, `:` and its text, so no value can imitate a separator or another parameter. Its position is the copy stamp followed by the last row's sort values and ISIN (or the group's sort value and issuer name).
- **Next page.** The next page is the rows of the serving copy that sort strictly after that position, by the same comparator.
- **Why a keyset, not an offset.** Consecutive pages may be served by different execution environments, whose copies were loaded at different moments, or by the same environment after a refresh. A copy version plus an offset is therefore not used: a refresh between pages would shift every offset.
- **Effect of a refresh between pages.** Rows that did not change neither repeat nor shift. A row whose sort value changed between the two copies can move across the page boundary, and so repeat or be skipped. A row added or removed between copies appears or disappears in the pages still to come.
- **Copy stamp.** The token also carries the copy's `latestTradeDate` (`-` when the copy has none) and as-of date, each followed by a comma, at the start of its position. When the serving copy has different ones, paging still continues by position, and the response's `latestTradeDate` shows the newer state. A malformed stamp is a malformed position (`400`).
- **Foreign tokens.** A token used with other parameters is `400`.
- **Token length.** The position holds the issuer name on group pages and on `sort=issuer` row pages, so a token's length grows with the name. The list use case keeps every token it issues within `PageToken`'s 1,024-character cap (`PageToken.MAX_LENGTH`) in three ways (D12b):
  - the scope is hashed (above), so the filters, including 20 issuer names of 256 characters and a `group` key, add a fixed 43 characters;
  - within an expansion (`group=<groupKey>`) the row position leaves out the issuer name, written as unknown, and the next request takes it from the group key, which every row of the expansion shares;
  - otherwise it never issues a longer token: when the token after the page's last row or group would be longer than the cap, the page ends at its last row or group whose token fits, so it holds fewer than 50 and the next page starts right after it. A token's payload fits 755 UTF-8 bytes, of which version, scope and stamp take 72, so a name of up to about 600 UTF-8 bytes always fits: every name of at most 200 characters, and every ASCII name of the 256 characters an `issuer` value may have. A page all of whose 50 rows or groups carry a longer name cannot end anywhere and fails with `500` rather than issue a token that a later request would refuse (tech debt).
  The tests walk every sort and both modes over issuer names of 256 characters, three-byte and supplementary, and check a token of exactly 1,024 characters and one a little longer.

**Response.**

```json
{
  "latestTradeDate": "2026-11-27",
  "asOfDate": "2026-11-28",
  "latestTradeAgeDays": 1,
  "stale": false,
  "volumePeriod": "1M",
  "items": [
    {
      "isin": "INE831R08076",
      "issuerName": "ADITYA BIRLA HOUSING FINANCE LIMITED",
      "bseScripCode": "976009",
      "bseShortName": null,
      "rating": {
        "grade": "AA", "notch": "AA+", "text": "IND AA+/Stable",
        "agency": "INDIA_RATINGS", "agencyName": "INDIA RATING AND RESEARCH PVT. LTD",
        "ratingDate": "2025-02-15", "outlook": "Stable"
      },
      "ratings": [
        { "grade": "AA", "notch": "AA+", "text": "IND AA+/Stable",
          "agency": "INDIA_RATINGS", "agencyName": "INDIA RATING AND RESEARCH PVT. LTD",
          "ratingDate": "2025-02-15", "outlook": "Stable" }
      ],
      "couponRate": { "value": 8.94, "unit": "PERCENT" },
      "incomePerLakhFaceValuePerYear": 8940.00,
      "interestFrequency": "YEARLY",
      "structure": "REGULAR",
      "redemptionDate": "2029-06-08",
      "matured": false,
      "timeToMaturity": { "value": 2.5, "unit": "YEARS" },
      "lastTrade": { "tradeDate": "2026-11-27", "closePrice": 114200.00, "faceValue": 100000.00, "tradedVolume": 14 },
      "tradedVolume": 120,
      "backing": "UNSECURED",
      "repaymentPriority": "SUBORDINATED",
      "issuerType": "NON_PSU",
      "industry": "Housing Finance Company",
      "taxTreatment": "TAXABLE",
      "sharesListed": "NOT_LISTED",
      "defaultOnRecord": false,
      "creditEnhanced": false,
      "ytm": { "value": 0.076917402113, "percent": 7.69, "reason": null }
    }
  ],
  "groups": null,
  "nextToken": "djEK…"
}
```

Top-level fields:

- `latestTradeDate` and `asOfDate` are the serving copy's (section 20.6).
- `latestTradeAgeDays` and `stale` (decision 0016) are the data age of `latestTradeDate` (section 20.6): whole calendar days to `asOfDate`, never negative, and whether that is more than 7. Both are `null` when `latestTradeDate` is. The webapp's stale banner shows them as sent.

Item fields:

- Every property is always present; a value without a source is `null`.
- `rating` is the lead rating; it is `null` when the row is `UNRATED`.
- A rating's `notch` is the notch's label as written in section 20.6 (`AA+`, `BBB-`), never an identifier such as `AA_PLUS`; the controller tests (D14) check it.
- `ratings` holds every agency's current rating, ordered by the agency preference of section 20.6, then agency name, with a missing name last. An entry without a notch has `notch: null` and grade `UNRATED`. Every entry has its agency group.
- `lastTrade` is never `null` inside the universe; its fields may be.
- `tradedVolume` is for the response's `volumePeriod`.
- `defaultOnRecord` is `true` when any entry of `ratings` has notch `D` (section 20.6), whatever `rating` is.
- `creditEnhanced` is `true` when any entry of `ratings` has text marked `(CE)` or `(SO)` (section 20.6, decision 0013).
- `ytm` (`ScreenerYieldFigure`, decision 0020) is never `null`: `value` is the stored XIRR of the row's latest BSE summary (section 20.6), a decimal yield with 12 decimal places; `percent` is `value` × 100 rounded half up to 2 decimal places (a tie rounds away from zero, so −0.005 gives −0.01), for display (the one rounded value of this response, as `heightPercent` is in section 20.13); `reason` is `null` when both are set, and otherwise one of `NO_PRICE`, `MATURED`, `NO_CASH_FLOWS`, `MISSING_FUTURE_AMOUNTS`, `INCONSISTENT_SCHEDULE`, `NOT_CONVERGED`, `OUT_OF_RANGE`, `CALCULATION_ERROR` or `NOT_YET_COMPUTED`, with `value` and `percent` `null`. A stored out-of-range value is never sent (section 24.6). The page token's position writes `ytm.value` as a plain decimal, or unknown.
- `bseShortName`, `industry`, `taxTreatment` and `sharesListed` (decision 0024) are the row's values of section 20.6: the latest BSE summary's short name and the finest industry level as stored, each `null` without one, and the two derived values, never `null` (the example's values are illustrative). List rows carry no other field of decision 0024; one bond's details carry them (section 20.12).

Group mode:

- `items` is `[]`, and `groups` is a list of `{ "groupKey", "issuerName", "bondCount", "bestRating", "worstRating", "couponRange", "maturityRange", "tradedVolume", "issuerType", "defaultOnRecordCount", "bond" }`.
- `defaultOnRecordCount` is the number of the group's rows that are a recorded default.
- `bestRating` and `worstRating` are `{ "grade", "notch" }` of the best and worst lead ratings among the group's rows, or `null` when none is rated.
- `couponRange` is `{ "min", "max" }` of `Percent`, and `maturityRange` is `{ "earliest", "latest" }` of dates. Each is `null` when no row has a value.
- `tradedVolume` sums the period over the group.
- `issuerType` is the rows' common issuer type, or `NOT_KNOWN` when they differ.
- `bond` is the single row when `bondCount` is 1, otherwise `null`, so the webapp shows it as a plain row.

Responses carry a yield only in `ytm` (decision 0020), and never S3 locations, the internal field-source map or source URLs (the section 20.1 rules apply).

**Errors**, checked in this order:

1. `403` problem when the origin header of section 20.10 is missing or wrong. This is checked before anything else is read.
2. `400` problem, which names at most the parameters involved and never a value, for any of:
   - an unknown parameter name (the detail then names no parameter, since the name is the caller's text), or a known one the route does not take;
   - a value outside its allow-list;
   - a malformed or out-of-range number, or `couponMin > couponMax`;
   - too many or too long values, or two different values of a single-valued parameter;
   - `group` together with `groupBy`, or a bad `group` key;
   - a token not issued for these parameters.
3. `503` with `Retry-After` when the copy is stale and its reload fails or times out (section 20.9).
4. `500` otherwise.

### 20.8 Screener facets

Agreed (2026-11-28, decision 0011). `GET /v1/screener/facets` accepts the filter parameters of section 20.7 and `issuerSearch` (text, at most 64 characters). Any other parameter, including the list parameters, is `400`. It is computed from the same in-memory copy as the list, so a facets response and a list response served by one copy always agree.

```json
{
  "latestTradeDate": "2026-11-27",
  "asOfDate": "2026-11-28",
  "latestTradeAgeDays": 1,
  "stale": false,
  "totals": { "matching": 812, "ratedAOrBetter": 640, "issuers": 233 },
  "groups": {
    "ratingGrade": [ { "value": "AAA", "count": 120 }, { "value": "AA", "count": 301 } ],
    "ratingAgency": [ { "value": "CRISIL", "count": 210 } ],
    "issuerType": [], "security": [], "seniority": [], "interestFrequency": [], "structure": [],
    "taxTreatment": [], "sharesListed": []
  },
  "issuers": [ { "name": "ADITYA BIRLA HOUSING FINANCE LIMITED", "count": 12 } ],
  "industries": [ { "name": "Non-Banking Financial Company (NBFC)", "count": 590 } ],
  "industryNotKnownCount": 7,
  "couponHistogram": {
    "bins": [ { "from": 0, "to": 0.5, "count": 3 }, { "from": 15.5, "to": null, "count": 1 } ],
    "unknownCount": 40
  },
  "maturityHistogram": {
    "bins": [ { "fromMonths": 0, "toMonths": 6, "count": 50 }, { "fromMonths": 114, "toMonths": null, "count": 7 } ],
    "unknownCount": 10,
    "maturedCount": 0
  },
  "priceHistogram": {
    "bins": [ { "from": 0, "to": 100, "count": 0 }, { "from": 100000, "to": 200000, "count": 412 }, { "from": 10000000, "to": null, "count": 0 } ],
    "unknownCount": 5
  },
  "creditEnhancedCount": 37
}
```

**Totals** apply every filter:

- `matching`: the matching rows.
- `ratedAOrBetter`: the matching rows whose lead grade is `AAA`, `AA` or `A`.
- `issuers`: the distinct non-null issuer names among them.

The webapp computes "% rated A or better" from the two counts for display; the API returns counts only. That ratio is browser arithmetic the webapp records as tech debt for a follow-up (decision 0016 leaves it out of scope).

**Groups.** Each list in `groups` holds every value of its group in the order of section 20.7's table, zeros included. Each count applies every filter except that group's own.

- For the single-valued groups, a chip's count is the number of rows the list would hold if that chip were the group's only selection (AC-4).
- `ratingAgency` counts, for each agency group, the rows rated by that group (its rated-by set contains the group). A row rated by several agencies is counted under each, so these counts can add up to more than the total. The webapp says so next to the chips.

**`issuers`.**

- It applies every filter except `issuer`.
- It lists the issuers whose names contain `issuerSearch`, ignoring case; all issuers when `issuerSearch` is absent.
- It keeps the 40 with the most rows, ordered by count and then by name ascending.
- Every selected `issuer` value is added if missing, with its count, which may be 0, whether or not it contains `issuerSearch`. The added values follow the 40, in the same order (count, then name).
- Names compare in `C` (code-point) order. `issuerSearch` is matched as plain text, ignoring case character by character, as `q` is. Rows without an issuer name are not listed.

**`industries`** (decision 0024) follows the rules of `issuers` with the industry group in place of `issuer`:

- It applies every filter except the industry group (`industry` and `industryNotKnown`).
- It keeps the 40 industries with the most rows, ordered by count and then by name ascending in `C` order; every selected `industry` value is added if missing, with its count, which may be 0. There is no search parameter for it: NSDL's finest level had 26 distinct values in the profiled files.
- Rows without an industry are not listed; `industryNotKnownCount` counts them, over the same filters, and is the count of the `industryNotKnown` choice.

**`couponHistogram`** applies every filter except the coupon range.

- 32 bins of 0.5 percentage points from 0. Bin `k` holds coupons in `[k/2, (k+1)/2)`, compared as `BigDecimal`s.
- The last bin is open-ended (`to: null`) from 15.5.
- `unknownCount` counts rows without a coupon.

**`maturityHistogram`** applies every filter except the maturity range.

- 20 bins of 6 months. Bin `k` holds rows whose whole months from the as-of date to the redemption date are in `[6k, 6k+6)`. The whole months are the largest `m` for which the as-of date plus `m` calendar months (section 20.6) is on or before the redemption date, so bin `k` holds the redemption dates from as-of + `6k` months up to the day before as-of + `6k+6` months, on the same calendar-month dates the maturity filter computes (as-of + `12·y` months). The filter's maximum date is inclusive, while a bin's upper edge is exclusive. A row counts in `maturedCount` by its `matured` flag (section 20.6), the value that `includeMatured` reads. From 31 August, 28 February is 6 whole months.
- The last bin is open-ended from 114 months.
- `unknownCount` counts rows without a redemption date.
- `maturedCount` counts matured rows, which are present only with `includeMatured=true`.

**`priceHistogram`** (decision 0013) applies every filter except the price range.

- 17 bins on a 1–2–5 scale. Their lower edges in rupees are 0, 100, 200, 500, 1,000, 2,000, 5,000, 10,000, 20,000, 50,000, 1,00,000, 2,00,000, 5,00,000, 10,00,000, 20,00,000, 50,00,000 and 1,00,00,000. Bin `k` holds close prices in `[edge k, edge k+1)`, compared as `BigDecimal`s. One scale covers bonds of ₹1,000, ₹1 lakh and ₹10 lakh face value.
- The last bin is open-ended from ₹1 crore.
- `unknownCount` counts rows without a close price.
- The edges are also the stops of the webapp's log-scale price slider, so the browser computes no scale.

**`creditEnhancedCount`** (decision 0013) counts the credit-enhanced rows over every filter except `creditEnhanced`: the rows the list would hold with `creditEnhanced=true`.

`latestTradeAgeDays` and `stale` (decision 0016) are as in section 20.7, from the same copy: the webapp's stale banner shows them as sent and compares no date.

Errors are as in section 20.7.

### 20.9 Screener copy: loading, refresh and performance

Agreed (2026-11-28, decision 0011, revised at G2 review: an in-memory copy replaces a live statement per request).

Targets:

- Per route, server-side, at warm start: p95 ≤ 300 ms and p99 ≤ 800 ms. The assumed (requirement assumption 5) data volume is ~10⁴ securities and up to ~250 trade days × securities in summaries. The instance is `db.t4g.micro` (section 21.2), and each load statement must finish within the reader role's 10-second `statement_timeout` (section 23.5).
- Requests served from the copy are measured against these targets. A request that reloads the copy is measured separately (section 20.10; see 'Latency targets' below).

**The copy.** `ScreenerCopy` is an immutable snapshot built by `ScreenerRowBuilder`. It holds:

- every universe row, with its derived attributes (section 20.6), its `ratings` list, and its traded-volume sums for all 14 periods;
- the anchor date and the as-of date;
- the clock time it was loaded.

`ScreenerCopyHolder` keeps at most one copy per execution environment. List, group, expansion, facets, histograms, issuers and totals are all computed from that one copy, by filtering, sorting and counting in memory.

**Loading.** One read-only `REPEATABLE READ` transaction as `processing_reader` runs a fixed set of statements, an anchor read and three statements, so all of them see the same moment. Each statement is bounded by the 10-second `statement_timeout`. The transaction first sets `work_mem` to 32 MB and `statement_timeout` to 10 seconds locally (`set_config(…, true)`), so the bounds hold whatever role runs it, then reads the anchor date. Every date the statements compare with is a bound parameter computed in Java from the anchor: the universe start (`VolumePeriod.TWELVE_MONTHS.windowStartExclusive(anchor)`) and each period's exclusive window start (`VolumePeriod.windowStartExclusive(anchor)`), plus the as-of date; no statement does date or interval arithmetic. Statements 2 and 3 select the universe with the same bound window (an `EXISTS` on the V12 index). With no anchor nothing else is read (D8, 2026-11-30).

1. **Universe, latest trade and volumes.** Per security, read from `securities` with two lateral reads on `security_daily_market_summaries_bse_by_isin`:
   - an index-only range read of that ISIN's BSE summaries over `(anchor − 12 months, anchor]`. It gives their count and the 14 volume sums, as `sum(traded_volume) FILTER (WHERE trade_date > anchor − P)`. A security with no summary in the window (count 0) is not in the universe;
   - a read of its latest summary on or before the anchor on the same index: price, face value, volume, scrip code and trade date from the index, and since decision 0024 the BSE short name, which the index does not include, from that one summary row (one heap fetch per security, about 10⁴ per load).
   - since decision 0020, a `LEFT JOIN` on `security_yields`' primary key with that summary's `(isin, trade_date, 'BSE')`: its `xirr` and `xirr_reason`. One primary-key probe per security; no row gives `NOT_YET_COMPUTED`.

   Since decision 0024 the statement also reads from `securities` the bond name, the three former issuer names, the finest industry level, `tax_free` and `issuer_cin` (section 20.6); the row keeps the two derived values, not the texts.

   The statement is written per security on purpose (D8a, 2026-11-30). Grouping every summary in the window in one aggregate lets the planner choose a parallel `Seq Scan` of the summaries table when the whole table lies in the window, which is the worst-case seed. `I-SCR-15a` forbids that scan. The anchor comes first, from the end of the existing `(trade_date, exchange_name, isin)` index, in its own `max(trade_date)` read before statement 1, because the window starts bound in statement 1 are computed from it.
2. **Current ratings.** Every agency's current rating for the universe: `DISTINCT ON (isin, rating_agency_name)` over `CURRENT` ratings, ordered by rating date (undated last), then recording time, then `id`, which is the choice of `CurrentRatingSelector` for `GET /v1/securities/{isin}`. This is about 10⁴–10⁵ rows read once per load; the transaction sets `work_mem` locally to 32 MB so the sort stays in memory.
3. **Cash flows.** Per universe ISIN, read on `security_cash_flows_interest_by_due_date`:
   - the count of distinct interest dates, capped at 2 (for the `AT_MATURITY` rule);
   - the up to 5 dates from the latest one on or before the as-of date;
   - the last 5 dates, read for every row: a matured row, and a row whose dates from the as-of date reach the end of the schedule with a date after the as-of date, classify these (section 20.6). Redemption comes from statement 1.

   Each ISIN's partial-redemption flag comes from `security_cash_flows_partial_redemptions`.

The rows are mapped to `BigDecimal`, `BigInteger` and `LocalDate` without rounding. `ScreenerRowBuilder` then applies every rule of section 20.6 in Java.

**Refresh inside an invocation.** No background thread or timer exists (AGENTS.md: work happens inside an invocation). Refresh works like this:

- When a screener request or a warm-up event (section 20.10) arrives, the holder checks the copy's age against the injected clock.
- With no copy, or one older than 60 minutes, that request loads a new copy before answering, then replaces the old one.
- A warm-up event (section 20.10) reloads its environment's copy once it is older than 55 minutes, so the environment the warm-up keeps never serves a copy past its hour and its visitors never wait for a load. Only the first request of a new environment, or of one the warm-up does not reach, pays a load.
- Lambda gives an execution environment one invocation at a time, so two requests never refresh the same copy concurrently. `ScreenerCopyHolder` still synchronizes its calls (D11), so a concurrent caller, such as a test, never loads twice or sees a half-replaced copy; uncontended, the lock costs nothing measurable. Different environments refresh independently and may hold copies loaded up to 60 minutes apart.
- The request that reloads pays the load time: the anchor read and three statements, the transfer of about 10⁴ rows and the build. This is estimated (not measured) at one to a few seconds at the worst-case volume, below the 29-second integration timeout. `I-SCR-15a` measures it.
- If the load fails or times out, that request answers `503` with `Retry-After`. The stale copy is dropped and never served beyond its 60 minutes, and the next request tries again. A failed warm-up keeps a copy still within its 60 minutes, so one failed warm-up never turns into a visitor's load or `503`: requests serve that copy until it is due and then load (D11). Every `DataAccessException` of the load becomes `ScreenerCopyUnavailableException`, a `TransientDataAccessResourceException`, which the existing `503` handler answers; a programming error is not relabelled and stays a `500`. A failed warm-up fails its invocation.

**SnapStart.** The copy is never part of the snapshot. Nothing loads it while the function initializes: no database connection opens at startup (section 23.1), and the holder starts empty. The copy's age comes from the clock at each use, so even a copy that somehow existed at snapshot time would be reloaded on its first use after a restore. `I-SCR-14` asserts that starting the application context performs no screener load.

**Memory.** The read function has 1,024 MB on arm64 with SnapStart (`infra/application/functions.tf`). This is an estimate, not a measurement:

- One row was about 2 KB: ISIN, the issuer name (shared across rows), five `BigDecimal`s (the yield since decision 0020), three dates, enums, 14 `BigInteger` volume sums, and about two rating entries.
- Decision 0024 adds, per row, the bond name (at most 95 characters in the profiled NSDL files), the BSE short name (12), up to three former issuer names (one on average, about 60 characters) and the industry level, shared across rows (26 distinct values), and two enum references (tax treatment and listed shares): about 0.6 KB more with Java's string overhead, so about 2.6 KB a row.
- 10⁴ rows are therefore about 26 MB.
- Two copies exist briefly during a refresh, about 52 MB.
- Per-request working sets, such as an index array of 10⁴ references to sort, are a few hundred kilobytes.

The memory setting does not change. `I-SCR-15a` measures the retained heap of one copy at the worst-case volume, and the PR records it. If it exceeds 200 MiB, `I-SCR-15a` fails and the memory setting is revisited at the gate.

**Indexes** (re-evaluated at G2 review). Only what the load statements need is kept, as migrations V12–V14 (section 22.1):

| Migration | Index | Why the load needs it |
|---|---|---|
| V12 | `security_daily_market_summaries_bse_by_isin`, covering | Step 1 reads up to 2.5 million summaries per load, one index-only range read per security plus one latest-summary read. Without the covering index every summary row would be fetched from the table |
| V13 | `security_cash_flows_interest_by_due_date`, partial | Step 3 needs each ISIN's interest dates in order and only a handful of them. Without it each load would scan and sort every cash flow |
| V14 | `security_cash_flows_partial_redemptions`, partial | Step 3's flag becomes an index-only semi-join over a few rows, instead of a second full scan of cash flows |

The current-ratings index of the earlier design is dropped. Its sort now happens once per load per environment, not once per request.

**In-memory work per request.** Each request does the following over the copy's rows:

1. One pass to evaluate the filter groups.
2. For the list: a sort of the matching rows by the comparator, then the 50 rows after the page position.
3. For facets: one pass computing the nine chip groups (seven before decision 0024; each with its own group's filter left out), the histograms, the issuers, the industries (decision 0024) and the totals.
4. For a bond's position (decision 0025, section 20.14): one pass that filters and compares each matching row with the bond; no sort.

At 10⁴ rows this is estimated in milliseconds. `sort=volume` with `12M` is no heavier than any other sort, so the earlier volume-sort fallback is removed.

**Proof: `I-SCR-15a` and `I-SCR-15b`.** The seed is 10,000 securities, 250 trade days of BSE summaries for each (2.5 million rows) with a yield record for each (decision 0020), one to three current ratings, and 10–40 interest cash flows per security. Since decision 0024 every seeded security has a 95-character bond name, three 100-character former issuer names and one of 30 industry levels, and every summary a 12-character short name, so the seed is the worst case of the new fields too. It runs in PostgreSQL 16 limited to 2 CPUs and 1 GiB of memory, with `shared_buffers` at 256 MB.

Both cases carry the JUnit tag `load`. That tag is excluded from `make test-integration` and run by the `test-load` Makefile target (added with `I-SCR-15a`). A separate CI job runs that target on pull requests that touch `screener/**` or `db/migration/**`. It is not part of the `ci passed` check. Its result is required (checked by the reviewer) on the PRs that add each case, and informational afterwards. The seed is the design's worst case above. Each run prints the CI runner's size (vCPUs, memory, architecture) next to its numbers.

It measures:

- **(a) Refresh, `I-SCR-15a`.** Ten loads: their wall time, and the database CPU time of each, from the PostgreSQL container's cgroup CPU usage over the load. Also the retained heap size of the resulting copy.
- **(b) In-memory serving, `I-SCR-15b`.** 2,000 requests from 10 concurrent clients against one loaded copy, with no reload during the run. Reported as p50, p95 and p99 on separate lines for bonds and facets.

The bonds mix is:

| Share | Requests |
|---|---|
| 30% | default list |
| 15% | one chip filter |
| 10% | a coupon or maturity range |
| 10% | search |
| 10% | `sort=volume`, any period |
| 15% | group mode or a group expansion |
| 10% | next pages |

Each bonds request is paired with its facets request, plus 10% extra facets-only requests with `issuerSearch`. Since decision 0025 each bonds request is also paired with a position request (section 20.14) for a bond of its first page, with the same filters and sort, reported on its own line; and 5% of the search requests carry words found only in bond names, short names or former names (decision 0024).

`I-SCR-15a` fails when a load exceeds 10 seconds, or its plan contains a `Seq Scan` on summaries or cash flows, a node that sorts on disk or any temporary blocks written, or the universe statement's plan does not read `security_daily_market_summaries_bse_by_isin`. It also fails when the credit model below puts 10 loads an hour above half of the baseline, or one copy retains more than 200 MiB, and prints both figures. `I-SCR-15b` fails when a bonds, facets or position line exceeds p95 300 ms or p99 800 ms.

**Statement 1's shape (D8a, measured 2026-11-30).** The first form of statement 1 grouped every BSE summary in the window in one aggregate. On the worst-case seed the planner read it with a parallel `Seq Scan`, so `I-SCR-15a` failed. Four forms were tried. Two, V0 and V3, were timed over ten runs each and are tabulated below; V1 and V2 were checked for plan shape only, as both kept the `Seq Scan`. A run was the four load statements as `processing_reader`, without the Java build of the copy, on a 10-vCPU arm64 machine:

| Form | Summaries read by | Database CPU-s per run, mean / max | Run wall time, median / max | `I-SCR-15a` |
|---|---|---|---|---|
| V0, one grouped aggregate (the first form) | parallel `Seq Scan` | 2.585 / 2.957 | 2,546 / 3,055 ms | fails |
| V3, per-security lateral range reads (adopted) | index-only range reads on V12 | 1.691–2.099 / 2.023–2.191 (two passes) | 1,665–2,090 / 2,193–2,505 ms (two passes) | passes |

With V3's highest CPU time, 10 loads an hour cost 10 × 2 × 2.191 ≈ 43.8 CPU-seconds, about 6.1% of the 720 CPU-second baseline.

Two alternatives were rejected:
- **V1, filtering at query level** (`traded_volume > 0` in the grouped read). It changes which securities are in the universe: one whose window volumes are all null or 0 would drop out. It also leaves the plan unchanged: a `Seq Scan` that removes 2% of the seed's rows (its null volumes).
- **V2, a further covering index** `(trade_date, isin) INCLUDE (traded_volume) WHERE exchange_name = 'BSE'`, alone or with V1. The planner ignores it and keeps the `Seq Scan`. It would cost a migration, about 97 MB at the worst case, and about 16 ms more per 10,000-row trade day written.

Forcing the plan with `enable_seqscan` off was measured only for comparison and is not used: the load runs with normal planner settings.

Both print their measurements for the PR description. `I-SCR-15a` runs in the loader PR, as a gate before the code that serves from the copy. `I-SCR-15b` runs after the controller and request observer exist, as a gate before the routes PR.

**Credit model.** The burstable `db.t4g.micro` sustains about 0.2 vCPU-seconds per second at its baseline without spending credits. The worst case adds up as follows:

- Each execution environment loads about once an hour: on its first request, then by the warm-up or a request when its copy reaches 55 or 60 minutes.
- The read function's reserved concurrency of 10 bounds the environments at 10. New environments (scaling out, or Lambda replacing an old one) add one load each.
- So the steady-state worst case is about 10 loads per hour, plus one per new environment.

With a safety factor of 2, because the CI runner is not Graviton:

```text
database CPU-seconds per hour = loads per hour × 2 × measured CPU-seconds per load
baseline budget per hour      = 0.2 × 3,600 = 720 CPU-seconds
```

`I-SCR-15a` prints the share of the hourly baseline that 10 loads use, and the number of loads per hour the baseline sustains; the plan records both. At this lifetime a shortfall is not expected; if the measured share exceeds half of the baseline, `I-SCR-15a` fails and implementation stops after the loader PR (D8a, before D11) and a new decision is taken with the owner (decision 0011).

Request volume does not reach the database: rows are computed in memory, so the screener's database load depends on environments, not requests.

**Capacity.**

- Each screener route has a throttle of 10 per second, burst 20 (section 20.10). The read function's reserved concurrency of 10 is the next limit.
- A request served from the copy holds an environment for milliseconds; a reloading one holds it for seconds.

**Latency targets (agreed at G2 review).** The p95 ≤ 300 ms and p99 ≤ 800 ms targets apply to requests served from the copy. Requests that reload it are measured and reported separately (`ScreenerLatency` with `Refreshed=true`, and `ScreenerCopyLoad`); they are rare at a one-hour lifetime.

### 20.10 Screener access, caching, warm-up and observability

Agreed (2026-11-28, decision 0011, revised at G2 review).

**Path in.**

- Browsers do not call `processing.kagent.app` for the screener. The webapp's CloudFront distribution has a `/v1/screener/*` behaviour whose origin is `processing.kagent.app` (bond-screener-web LLD section 8).
- The site therefore calls same-origin relative paths, and no CORS header is sent or needed.
- The routes stay public API Gateway routes on the read function (section 23.2), but only requests carrying the origin secret get past the first filter.

**Origin secret.**

- **Generation.** `infra/persistent` generates the secret with `random_password` (48 characters, letters and digits), one for each entry of `screener_origin_secret_generations` (default `["1"]`, at most two entries).
- **Storage.** The newest value goes into the SSM `SecureString` parameter `/data-processing-service/screener-origin-secret`. All values are a sensitive output of that root.
- **Read function.** `infra/application` passes the values to the read function as `SCREENER_ORIGIN_SECRETS`, comma-separated.
- **Webapp.** The webapp's Terraform reads the parameter, and CloudFront sends the value as the `X-Screener-Origin-Secret` header.
- **Where the values live.** In both repositories' Terraform states and in the read function's environment (encrypted at rest by Lambda). The read function makes no SSM call, so its IAM role and the network are unchanged.

**Origin check first.** `ScreenerOriginFilter` runs on `/v1/screener/*` before the controller: before parameter parsing, before the copy is touched, before any database work.

- A missing header, or one equal to no accepted value (compared in constant time against each), gets a `403` problem with `Cache-Control: no-store` and a fixed detail. The problem type is `FORBIDDEN` (`urn:bond-platform:problem:forbidden`), and the detail is "The screener routes are served only through the bond screener site." The comparison is exact, case included, and with the whole header: the header must arrive as exactly one value, so a repeated header or one containing a comma (which the container splits into several values) is refused, as is an empty one. The header name is matched in any case, since API Gateway's payload 2.0 sends it in lower case.
- The header's value is never logged.
- Accepting up to two values allows rotation.
- **Which paths.** The check applies to `/v1/screener` and every path below it. The raw path is matched after removing `;` parameters, decoding it as UTF-8, merging repeated slashes and ignoring case, so no spelling the router resolves to a screener route skips the check. A path that cannot be decoded is matched as it is.
- **Filter order.** `SecurityHeadersFilter`, then `ScreenerRequestObserver`, then this filter, then `RequestCharsetFilter`. A refusal therefore carries the security headers and is timed and counted. Because the character set is not yet checked, the filter never decodes with the request's declared character set, and it writes the problem through `RequestWithoutContentType`, as `RequestCharsetFilter` does.
- **Startup check.** With `data-processing.api.read-routes` on, the application refuses to start when `SCREENER_ORIGIN_SECRETS` is missing or empty, has more than two comma-separated values, or has a value under 32 characters (an empty one included). Values are not trimmed. No error message contains a value.

**Rotation runbook.**

1. In this repository, append a new generation to `screener_origin_secret_generations` (for example `["1", "2"]`) and merge. The deploy creates the new value, the read function accepts both, and the SSM parameter now holds the new one.
2. In bond-screener-web, run the deploy workflow (`workflow_dispatch`). CloudFront now sends the new value. Confirm that `ScreenerRequest` with `Outcome=FORBIDDEN` stays flat.
3. Back in this repository, remove the old generation (`["2"]`) and merge. Only the new value is accepted.

An `infra/application` teardown and re-apply changes nothing, because the values live in `infra/persistent`.

**Accepted residual risks.**

- A direct caller of `processing.kagent.app/v1/screener/*` still invokes the read function and is refused with `403`, without database or copy work. Its requests still count against the screener route throttles.
- There is no per-IP limit in v1. AWS WAF is deferred (decision 0011), and it could only protect the CloudFront path, because it cannot be attached to an HTTP API.
- A scraper that varies its query strings bypasses the shared cache. Its requests are served from memory and cost the database nothing more, but the route throttles are its only limit.
- Because the values are in the read function's environment, any principal with `lambda:GetFunctionConfiguration` on it can read them, including in the Lambda console.

**Throttles** (G2 review).

- Each screener route has its own API Gateway route throttle of 10 requests per second, burst 20 (`route_settings`).
- The stage default stays 20 per second, burst 40.
- The read function's reserved concurrency of 10 is the next limit, and all read routes share it.
- Accepted risk: when the screener is saturated, the existing read routes can see `429`s or throttled invocations.

**Warm-up.**

- **Trigger.** An EventBridge rule `rate(5 minutes)` invokes the read function's live alias directly. Its target and permission exist only once the alias points at a version with `ReadApiHandler` (`enable_screener_triggers`, section 23.6). It follows the pattern of `infra/application/schedules.tf`: a rule, a target with a constant input, and an `aws_lambda_permission` for `events.amazonaws.com` scoped to that rule's ARN. It is gated by `enable_live_triggers`. EventBridge retries are 0, Lambda's asynchronous retries are 0, and the maximum event age is 300 seconds. The input is `{"screenerWarmUp": true}`. There is no HTTP request and no origin secret.
- **Handler.** The current `ApiGatewayHandler` streams every event into the API Gateway proxy, which would reject this payload. So the read function gets its own entry point, `ReadApiHandler`, in the `lambda` package:
  1. It reads the event, bounded by Lambda's 6 MB invocation payload; read requests have no body.
  2. If the event is a JSON object whose only member is `screenerWarmUp: true`, it calls `ScreenerWarmUp` from the started application context. That reloads the copy if it is absent or older than 55 minutes, and the handler returns `{"refreshed": true|false}`. If the load fails, the invocation fails (no retries are configured).
  3. Any other event is passed to the same API Gateway proxy as today.

  The submission function keeps `ApiGatewayHandler`.
- **Accepted limits.** The warm-up keeps one execution environment warm and loaded, not all of them, and it is not guaranteed, since Lambda may run it in a new environment. It occupies one of the 10 reserved slots for the length of a load. Visitors served by the warm environment never wait for a load; a visitor whose request lands in another, new environment does, once for that environment's hour.

**Caching.**

- A `200` carries `Cache-Control: public, max-age=60`, written exactly so. CloudFront's screener cache policy honours it: 60 seconds, keyed on the full query string.
- Problems carry `Cache-Control: no-store`, and CloudFront caches no `403` or `5xx` (error caching TTL 0). `ScreenerOriginFilter` sets `no-store` on every `/v1/screener` response before the check, and only the controller's `200` replaces it (D14). The shared exception handler also sets `no-store` on every problem it writes, on every route, replacing any value already set: a body that fails while it is written after the controller asked for `public, max-age=60` is a `500` that no cache keeps (D14 review R1).
- No screener response carries a CORS header: no CORS configuration exists, and a preflight `OPTIONS` gets none either.
- Freshness is up to about 61 minutes in all: the copy's hour plus the edge's minute (section 20.6).

**Request log.** When a request of `/v1/screener/bonds`, `/v1/screener/facets`, `/v1/screener/bonds/{isin}`, `/v1/screener/bonds/{isin}/volumes` or `/v1/screener/bonds/{isin}/position` completes (matched in the spellings the origin check matches; a bond's path is `/v1/screener/bonds/` and one non-empty segment, and its volumes' and position's paths add `/volumes` and `/position`; other screener paths are not observed), `ScreenerRequestObserver` writes one INFO line `Screener request served` with these fields:

| Field | Value |
|---|---|
| `route` | `bonds`, `facets`, `bond` (decision 0014), `volumes` (decision 0015) or `position` (decision 0025) |
| `status` | the final HTTP status: a `500` written after the controller asked for a `200` (a body that fails while it is written) is logged as `500`, and an exception that escapes every handler as `500` |
| `outcome` | `SUCCESS` for 2xx; `FORBIDDEN` for the origin check's 403 (the only 403 of these routes); `CLIENT_ERROR` for other 4xx; `SERVER_ERROR` for 5xx |
| `refreshed` | whether this request attempted to load the copy; a failed load is `true`. It is `ScreenerCopyHolder.loadAttempts()`, the count of load attempts, changed during the request; Lambda gives an environment one invocation at a time, so no other request can load in between. The `Refreshed` dimension of `ScreenerLatency` is the same value, so the latency targets (section 20.9) cover only requests served from the copy |
| `durationMs` | from the injected clock |
| `pageSize` | rows or groups returned; 0 for facets, positions and problems |
| `activeFilterGroups` | 0–18 (0–13 before decision 0013, 0–15 before decision 0024, which adds the industry, tax treatment and listed-shares rows, the industry group counting as one): the filter rows of section 20.7 set to other than their default; 0 for a forbidden request or one the parser refused. A refused `pageToken` is a `400` raised after the parse, so it keeps its count and mode |
| `mode` | `list`, `groups`, `group`, `facets`, `bond`, `volumes` or `position`; `null` when the query was not parsed (a `403`, or a `400` from the parser) |
| `sort` | the sort used (a position's included); `null` for the facets and when the query was not parsed |
| `exceptionClass` | only on a `SERVER_ERROR` caused by an exception: its class name, never its message. A page whose tokens cannot fit (section 20.7) shows `java.lang.IllegalStateException`, a failed load `ScreenerCopyUnavailableException` |

The controller stores the mode, sort, filter count and page size in the request (`ScreenerRequestDetails`); the observer reads them after the response is complete.

**Correlation.** The observer gives each request a `correlationId` from the injected `IdSupplier` and puts it in the logging context for the request's duration, so every line the request logs carries it as a top-level field: the request line, `Screener copy loaded` or `Screener copy load failed` of a load the request triggers, and the exception handler's line. `ProblemDetailFactory` takes the identifier from the logging context when there is one, so a screener problem's `correlationId` and `instance` are the request's. Other routes keep a fresh identifier per problem.

**Observing never changes a response.** A metric that cannot be recorded logs WARN `Metric not recorded` with `metric` and `exceptionClass`; any other failure of the observer logs WARN `Screener request not observed` with `exceptionClass`, and the request is served as it would be without the observer.
Other log lines:

- A load logs `Screener copy loaded` (INFO) with `trigger` (`request` or `warmUp`), `rows`, `durationMs`, `latestTradeDate`, and the age in seconds of the copy it replaced.
- A failed load logs `Screener copy load failed` (WARN) with `trigger` and the exception class only.
- A warm-up logs `Screener warm-up` (INFO) with `refreshed`.

The request log never contains parameter values, query text, issuer names, ISINs, page tokens, the origin header, unknown parameter names or IP addresses. The values of decisions 0016, 0020 and 0024 (data age, outstanding face value, purchase sums, liquidity statistics; yields; names, industry, tax treatment, listed shares, guarantees, option terms) add no field, line, metric, dimension or alarm (the `sort` field gains the value `ytm`), and the position route logs only the fields above, never the ISIN or its neighbours: they are worked out inside the existing routes, from reads those routes already make, and never logged. A `500` is still logged by the exception handler with its `correlationId`. The Lambda container's own access line (`LambdaContainerHandler`), which held the caller's IP address for every request on every route, is turned off by logging that class only at WARN; API Gateway's access log keeps each request (see below).

**Access-log exception (G2 review).**

- The existing API Gateway stage access log (`infra/application/api.tf`, 30-day retention) keeps `$context.identity.sourceIp` for every route, the screener routes included.
- API Gateway records the immediate caller. For requests through CloudFront that is an edge address; for direct callers it is their own address.
- There is no AWS WAF in v1, so no WAF log exists, and this access log stays the only per-client evidence.
- If WAF is added later with logging, its logs would also hold visitors' addresses, and this exception is revisited then.

**Metrics.** Recorded by the observer after the response is written (section 23.8):

| Metric | Unit | Dimensions | Recorded by |
|---|---|---|---|
| `ScreenerRequest` | Count | `Route` and `Outcome`; also `Route` alone | the observer, per request |
| `ScreenerLatency` | Milliseconds | `Route` and `Refreshed` (`true`/`false`: whether the request attempted a load, a failed one included) | the observer, per request; same duration as the log line |
| `ScreenerCopyLoad` | Milliseconds | `Trigger` (`request`, `warmUp`) | the holder, after each successful load |

**Alarms.** In `infra/application/alarms.tf`, on the existing topic. The topic has no subscriber: there are no notifications for this pilot, an accepted risk recorded in tech debt. There are eleven, all in this repository:

| Alarm | Condition | Runbook |
|---|---|---|
| `screener-bonds-latency`, `screener-facets-latency`, `screener-bond-latency` (decision 0014), `screener-volumes-latency` (decision 0015), `screener-position-latency` (decision 0025) | `ScreenerLatency` with `Refreshed=false`: p95 above 300 ms in 3 of 5 one-minute periods; missing data is not breaching | Check the read function's `Duration` and memory. Compare the slow requests' `mode` and `sort` in the request log. For `bond` and `volumes`, which read the database on every uncached request, compare the read's time with the database's load, and for `volumes` whether `ISSUER` series of issuers with many bonds are the slow ones. For `position`, which reads no database, a breach means the copy's one-pass scan is slow: compare with `bonds` at the same moment. A sustained breach after data growth is a design input, not a configuration change |
| `screener-bonds-5xx`, `screener-facets-5xx`, `screener-bond-5xx` (decision 0014), `screener-volumes-5xx` (decision 0015), `screener-position-5xx` (decision 0025) | `100 × ScreenerRequest{Outcome=SERVER_ERROR} / ScreenerRequest{Route}` above 1 for 5 consecutive one-minute periods, with absent server errors filled as 0 | Look for `Screener copy load failed` and `Storage unavailable` lines. A `503` storm means loads time out: compare `ScreenerCopyLoad` with the 10-second limit. For `bond` and `volumes`, also look for `QueryTimeoutException` in the exception handler's lines: their per-request read has a 5-second statement timeout, so a locked or overloaded summaries table fails them first |
| `database-cpu-credits` | `AWS/RDS` `CPUCreditBalance` of the instance below 50 for 3 consecutive five-minute periods | The section 20.9 credit model is exceeded, or something else loads the database. Count `ScreenerCopyLoad` per hour (about one per environment per hour is expected); many more means environments are being replaced often. Then look at the ingestion jobs, which share the instance |

In Terraform (D17): the latency alarms use `extended_statistic` `p95` with `datapoints_to_alarm` 3 of `evaluation_periods` 5. Each 5xx alarm is the metric-math expression `100 * FILL(errors, 0) / requests` over `ScreenerRequest` sums of 60 seconds with dimensions `Route` and `Outcome=SERVER_ERROR` (`errors`) and `Route` alone (`requests`); only the expression returns data, so a minute without requests is missing data and not breaching. The credit alarm takes the instance's `Minimum` over each five-minute period; its `DBInstanceIdentifier` is the persistent root's `database_identifier` output, and missing data is not breaching. Alarm names carry the `data-processing-service-` prefix of the other alarms. Every alarm's description names this table as its runbook.

Whether the instance runs in standard or unlimited credit mode is not recorded (`pending`). In unlimited mode a zero balance means surplus charges rather than throttling.

**Input limits.** Section 20.7's caps are checked after the origin check and before the copy is touched.

### 20.11 Screener components, configuration, and tests

Agreed (2026-11-28, decision 0011). A new feature package `screener` follows the layering of every feature: adapter → application → domain. ArchUnit rules U-ARCH-01 to U-ARCH-04 apply unchanged.

- It may use `shared` and the `review.domain` value `PageToken`.
- It depends on no other feature's application or adapter.
- AGENTS.md's repository map gains `screener/` in the PR that creates it.

| Package | Type | Contract |
|---|---|---|
| `screener.domain` | `ScreenerFilters` (record) | The validated filter groups of section 20.7, one component per filter row; `activeGroupCount()`; `queryWords()`, the `q` text split at every run of Unicode whitespace (`\p{IsWhite_Space}`), empty without `q`; built only by `ScreenerQueryParser`, and checks the same caps (`q` trimmed of Unicode whitespace as in section 20.7, 1–64 characters, so it has at least one word; at most 20 issuers of 1–256 characters; since decision 0024 at most 20 industries of 1–256 characters, and `industryNotKnown`, together one group of `activeGroupCount()`, and the `taxTreatment` and `sharesListed` sets) |
| `screener.domain` | `ScreenerBondMatcher` | `new ScreenerBondMatcher(filters, asOfDate)`, a `Predicate<ScreenerBond>` built once per request: splits the `q` words and works out the maturity bounds once, so testing a row allocates nothing. For the facets, `failedFacetGroups(row)` (package-private) gives the bits of the `FacetGroup`s the row fails (the nine chip groups, `issuer`, the coupon, maturity and price ranges, and `creditEnhanced`), or `EXCLUDED` when it fails `q`, `includeMatured` or `hideDefaults`, which no facet leaves out; `test` is "no bit". `q` words are matched as plain text, ignoring case character by character (`String.regionMatches`), over issuer name, ISIN, BSE scrip code and, since decision 0024, bond name, BSE short name and former issuer names; the industry group adds the bit `INDUSTRY`, and the two chip groups of decision 0024 their own bits. One pass over `n` rows is `O(n)` set and range checks plus the `q` substring scans |
| `screener.domain` | `SortOrder` (enum) | `asc` and `desc` with their wire names |
| `screener.domain` | `RatingGrade`, `RatingAgencyGroup` (with its preference order), `IssuerType`, `Backing`, `RepaymentPriority`, `InterestFrequency`, `Structure`, `TaxTreatment` (with `ofTaxFree(text)`) and `SharesListed` (with `ofCin(cin)`, decision 0024), `VolumePeriod`, `ScreenerSort` (enums) | The allow-lists of section 20.7 with their wire names; `ScreenerSort` carries its default order and builds its `Comparator` with `comparator(order, volumePeriod)` (nulls last in both orders; ISIN ascending as the last tie-break of every sort, so no two rows compare equal; the comparators read stored values and enum ordinals, so a comparison allocates nothing) and its group order with `groupComparator(order)` (the group sort value of section 20.7, unknown last, then issuer name ascending in `C` order with the unnamed group last). Both are built over the sort keys that a row or group and a `ScreenerPosition` share, so one comparator both orders rows and finds the rows after a position; decimals compare with `compareTo` |
| `screener.domain` | `Notch` | `Notch.read(text)`: the notch of section 20.6, or empty |
| `screener.domain` | `ScreenerSecurityRow`, `CurrentRatingRow`, `LastTrade`, `TradedVolumes`, `InterestSchedule` (records) | The raw values of the load statements (section 20.9) that `ScreenerRowBuilder` reads: per security its scalars (coupon, redemption date, issuer ownership type, collateral status, seniority; since decision 0024 bond name, former issuer names, finest industry level, tax-free text and CIN), latest BSE summary with its stored XIRR and reason (decision 0020; and its short name since decision 0024), the 14 volume sums, its `InterestSchedule` (distinct interest-date count capped at 2, the up to 5 dates from the as-of date, the last 5 dates; each list ascending; `frequency(redemptionDate, asOfDate)` applies the interest-frequency rule) and its partial-redemption flag; per agency its current rating with `first_recorded_at` |
| `screener.domain` | `CurrentRatingOrder` | The `ratings` list order (agency preference, then name) and the lead-rating order (preference, latest rating date with undated last, latest `first_recorded_at`, name); names in `C` (code-point) order, a missing name last |
| `screener.domain` | `Maturity` | `isMatured(redemptionDate, asOfDate)`: the matured rule of section 20.6 (redemption date before the as-of date; none is never matured), the one place every rule reads it; `bound(asOfDate, years)`: the as-of date plus `12·years` calendar months, refusing years that are not whole months |
| `screener.domain` | `ScreenerLoad` (record) | The raw values of one load: the anchor date (or none), every universe `ScreenerSecurityRow` once, and each one's `CurrentRatingRow`s; no rows without an anchor |
| `screener.domain` | `ScreenerRowBuilder` | `build(security, currentRatings, asOfDate)`: builds each `ScreenerBond` from the loaded raw values and the copy's as-of date, applying every rule of section 20.6: lead rating by agency preference, rated-by set, matured, frequency, structure, income, types. Pure |
| `screener.domain` | `ScreenerCopy` | Immutable rows plus anchor date, as-of date and load time; `asOfDateAt(instant)` is the instant's `Asia/Kolkata` date. It has no paging or facet method: the list and facets are computed over `rows()` by other domain types (paging by `ScreenerPage`, facets by `ScreenerFacets.of`, both below). In-memory only; safe to read concurrently |
| `screener.domain` | `CouponRange`, `MaturityRange` (records of `BigDecimal`) | Reject values off the 0.25 grid, out of range, or reversed; `isActive()` |
| `screener.domain` | `IssuerGroupKey` | Encodes and decodes `groupKey` (section 20.7): `n`, or `i.` and the unpadded URL-safe Base64 of the UTF-8 name; decoding a malformed key (over 1,024 characters, padded, not the one encoding of its bytes, not UTF-8) is empty; `matches(row)` selects an expansion's rows |
| `screener.domain` | `ScreenerPosition` | The last row's sort values and ISIN (`AfterBond`; for `rating` the lead notch and the coupon) or the last group's sort value and issuer name (`AfterGroup`), encoded as the `PageToken` position text: each field `-` when unknown, otherwise its length, `:` and its text. `decodeAfterBond(text, sort)` and `decodeAfterGroup(text, sort)` read it for the request's sort; decoding a malformed position is empty |
| `screener.domain` | `ScreenerBond`, `ScreenerRating`, `IssuerGroup`, `ScreenerPage`, `ScreenerFacets` (records) | The response content of sections 20.7 and 20.8, exact numbers only. `IssuerGroup.groupByIssuer(rows, period)` builds one group per issuer name plus the unnamed group, with the aggregates of section 20.7, the lowest price, which only the `price` sort reads, and the highest available yield, which only the `ytm` sort reads (decision 0020). `ScreenerBond` gains `ytm`, a `YieldFigure` (`value`, `reason`); since decision 0024 it also holds the bond name, BSE short name, former issuer names, finest industry and the derived `taxTreatment` and `sharesListed`, which `ScreenerRowBuilder` trims (blank is `null`) and derives from `ScreenerSecurityRow`'s stored texts, and which until the copy statement reads them (task D-4b1) are `null`, an empty list and `NOT_KNOWN`, so no list or facets result changes; `YieldFigure` and `YieldReason` are `screener.domain` types (section 24.1), which `bondyield` also uses, so no dependency points from `screener` to `bondyield`. `ScreenerPage.ofRows(rows, matcher, sort, order, period, after)` with `after` an `AfterBond`, and `ScreenerPage.ofGroups(rows, matcher, sort, order, period, after)` with `after` an `AfterGroup`, return the first 50 matching rows or groups that the comparator puts strictly after `after` (`null` for the first page), and the position after the last one when more follow; a position of another sort is refused. A group expansion (`group=<groupKey>`) calls `ofRows` with `matcher.and(key::matches)`, where `key` is the decoded `IssuerGroupKey`. The use cases of `screener.application` call them over the holder's copy |
| `screener.domain` | `ScreenerFacets` (record) | The counts of section 20.8 (the response without its two dates, which the use case takes from the copy). `ScreenerFacets.of(rows, filters, asOfDate, issuerSearch)` builds one `ScreenerBondMatcher` and makes one pass over the rows: a row failing no group counts in the totals and every facet, a row failing exactly one left-out group counts only in that group's facet, and any other row in none. Since decision 0024 it also counts the two new chip groups, the industries (the same top-40-plus-selected rule as the issuers, over every filter except the industry group) and `industryNotKnownCount`; these are computed but not serialised until the response gains them (task D-4b3). Then it sorts the issuer and industry names. `O(n + i log i)` for `n` rows and `i` issuers; the bins are found by binary search over 32 coupon edges and 20 maturity edges (as-of + `6k` months). `issuerSearch` is `null` or at most 64 characters. Nested records: `Totals`, `ValueCount` (a chip), `IssuerCount`, `IndustryCount` (decision 0024), `CouponBin`, `CouponHistogram`, `MaturityBin`, `MaturityHistogram`. `GetScreenerFacets` calls it over the holder's copy |
| `screener.domain` | `DataAge` (record, decision 0016) | `of(date, asOfDate)`: the data age of section 20.6, `days` (whole calendar days, 0 when the date is after the as-of date) and `stale` (`days` above `STALE_AFTER_DAYS`, 7), or `null` for a `null` date. Pure. The list and facets responses map the copy's anchor date through it, the bond details the bond's last trade date |
| `screener.domain` | `LiquidityStatistics` (record, decision 0016) | `of(volumes)`: the liquidity statistics of section 20.13 (`firstTradedDay`, `marketDays`, `daysTraded`, `longestNoTradeDays`, `lastTradedDay`) from a window's `DailyVolumes`, counted from the first traded market day; refuses a negative count, or exactly one of the two traded days `null`. Pure. `GetScreenerVolumes` builds it from the `DailyVolumes` it already reads, and `ScreenerVolumesResponse` writes it as `statistics` |
| `screener.domain` | `OptionDates` (decision 0024) | `firstStated(text)`: the one date an option's deadline text states, or empty (section 20.12, "Option terms"). Pure; never computes a date from a phrase |
| `screener.domain` | `OptionTerms` (record, decision 0024) | `of(dates, deadline, notice, priceBasis, asOfDate)`: `null` unless the option is on record (section 20.12: a meaningful deadline or notice text, or a meaningful piece among the first three of the dates text); otherwise the four texts, `firstDate` from `OptionDates` and `firstDatePassed`, whether `firstDate` is before `asOfDate` (`null` without a `firstDate`). The site words its option line from these alone |
| `screener.domain` | `Guarantor` (record), `GuarantorKind`, `IssuerNames` (decision 0024) | `Guarantor.of(guaranteedBy, nature, otherDetails, percent)` gives the kind and withholds the name, the nature text and the details unless the kind is `CORPORATE` or `GOVERNMENT`; `IssuerNames` keeps the former names in order without nulls |
| `screener.domain` | `BondPosition` (record, decision 0025) | `of(rows, matcher, comparator, isin)`: a lookup of the bond, then one pass giving `position` (or none), `total`, `previous` and `next` (section 20.14), both `O(n)` with no sort; refuses an ISIN that is not among the rows |
| `screener.domain` | `OriginSecrets` | The accepted values; `accepts(header)` compares in constant time against each; holds one or two values, each at least 32 characters |
| `screener.application` | `ScreenerSource` (port) | `load(asOf)`: the `ScreenerLoad` of the anchor read and three load statements in one read-only transaction; every failure of reading the database is a Spring `DataAccessException` subtype: a failing or timed-out statement as the driver reports it; a row that cannot be read into its values (a fractional volume, interest dates `InterestSchedule` refuses, a blank ISIN, a required column without a value) as `DataRetrievalFailureException`, raised where the row is converted, naming at most the column and never a stored value; and a transaction that cannot begin, commit or roll back (`TransactionException`, such as an unreachable database) as `DataAccessResourceFailureException` with its cause. A programming error is not relabelled |
| `screener.application` | `ScreenerCopyLoader` | `load()`: reads the injected `Clock` once, takes its `Asia/Kolkata` date as the as-of date, loads through `ScreenerSource` and builds every row with `ScreenerRowBuilder` into a `ScreenerCopy`; `ScreenerCopyHolder` loads through it. Nothing calls it at startup |
| `screener.application` | `ScreenerCopyHolder` | `current()` for a request and `currentForWarmUp()`: return the copy as a `HeldScreenerCopy` (the copy and whether this call loaded it), loading through `ScreenerCopyLoader` first when there is none or it is older than 60 minutes by the injected `Clock` (55 minutes for the warm-up); a copy exactly that old is served. A failed load drops a copy older than 60 minutes and keeps a younger one (only a failed warm-up can meet one), and throws `ScreenerCopyUnavailableException` for a `DataAccessException`. Logs `Screener copy loaded` and `Screener copy load failed` (section 20.10) and records `ScreenerCopyLoad` after each successful load through the `Metrics` port (a failure to record is logged and ignored); `loadAttempts()` counts the load attempts, failed ones included. One per execution environment; synchronized, though Lambda calls it from one invocation at a time |
| `screener.application` | `ScreenerCopyUnavailableException` | A `TransientDataAccessResourceException` wrapping the load's `DataAccessException`, so the existing handler answers `503` with `Retry-After`; its message names no stored value |
| `screener.application` | `GetScreenerBondPosition` (decision 0025) | `find(isin, filters, sort, order, volumePeriod)`: reads `current()` once and returns a `DatedBondPosition` (the copy's two dates and the `BondPosition`), or empty when the ISIN is not a row of the copy, which the controller answers with the details' `404` (`No screener bond has this ISIN.`), as `GetScreenerBondDetail.find` does |
| `screener.application` | `ListScreenerBonds`, `GetScreenerFacets`, `ScreenerWarmUp` | Use cases over `ScreenerCopyHolder`, each reading `current()` once per request. `ListScreenerBonds.list(filters, sort, order, volumePeriod, groupByIssuer, group, pageToken)` decodes and checks the whole page token before it reads the copy, so a refused token loads nothing: the scope (`ScreenerListScope`), the copy stamp, and the position for the mode (`decodeAfterBond` for rows and expansions, `decodeAfterGroup` for `groupBy=issuer`; in an expansion sorted by issuer, the position's issuer name is the group key's); calls `ScreenerPage.ofRows` (with `matcher.and(key::matches)` for an expansion) or `ofGroups` with the copy's rows, a `ScreenerBondMatcher` of the filters at the copy's as-of date, the sort, the order, the volume period and that position; and builds `nextToken` within the cap (section 20.7, "Token length"). It throws `InvalidPageTokenException` (`screener.application`, not `review.application`'s `InvalidQueryException`, which the rule above does not allow) for a foreign, changed or malformed token; `ScreenerController` (D14) answers it with a `400` `INVALID_REQUEST` problem naming `pageToken`. It returns a `ScreenerBondList`: the copy's anchor date as `latestTradeDate`, its as-of date, the volume period, the rows or groups and `nextToken`. `GetScreenerFacets.facets(filters, issuerSearch)` returns a `DatedScreenerFacets`: `ScreenerFacets.of` over the copy's rows with the copy's as-of date, and the copy's two dates. `ScreenerWarmUp.warmUp()` returns whether it loaded |
| `screener.application` | `ScreenerListScope`, `StampedPosition` (package-private) | `ScreenerListScope.of(...)`: the hashed canonical form of section 20.7, "Token". `StampedPosition`: the copy stamp and the `ScreenerPosition` text, `encode()` and `decode(text)` (empty when the stamp is malformed) |
| `screener.adapter.persistence` | `JdbcScreenerSource`, `ScreenerSql` | The anchor read and three statements of section 20.9 with bound parameters only; maps `NUMERIC` to `BigDecimal` with its stored scale and volumes to exact `BigInteger`s (a fractional volume fails rather than rounds); opens no connection until `load` |
| `screener.adapter.config` | `ScreenerConfiguration`, `ScreenerOriginConfiguration` | `ScreenerConfiguration` creates `ScreenerRowBuilder`, `ScreenerCopyLoader`, `ScreenerCopyHolder` (which starts empty), `ScreenerWarmUp`, `ListScreenerBonds`, `GetScreenerFacets` and `ScreenerQueryParser`; creating them reads nothing, so no copy loads while the application starts. `ScreenerOriginConfiguration`, only when `data-processing.api.read-routes` is on, builds `OriginSecrets` from `data-processing.screener.origin-secrets`, so an invalid setting fails startup |
| `screener.adapter.web` | `ScreenerOriginFilter` | The origin check of section 20.10, ordered before every other screener filter except the observer, so a refused request is timed and counted but nothing else runs. Sets `Cache-Control: no-store` on every screener response before the check (section 20.10, "Caching"). Exists only when the read routes are on |
| `screener.adapter.web` | `ScreenerController` | The five routes (`bond` since decision 0014, section 20.12; `volumes` since decision 0015, section 20.13; `position` since decision 0025, section 20.14, answered with `ScreenerPositionResponse`), only when `data-processing.api.read-routes` is on. Reads the raw query with `ScreenerQueryParser`, passes `ScreenerListOptions`' components to `ListScreenerBonds.list` or the filters and `issuerSearch` to `GetScreenerFacets.facets`, and answers `InvalidPageTokenException` with a `400` `INVALID_REQUEST` problem whose fixed detail names `pageToken` and never holds the token. `ScreenerCopyUnavailableException` reaches the shared handler (`503`, `Retry-After`), and the use case's `IllegalStateException` for a page whose tokens cannot fit (section 20.7) its generic `500`. Sets `Cache-Control: public, max-age=60` on a `200` (section 20.10). Stores the request's `ScreenerRequestDetails` once the query is parsed, and again with the page size once the use case has answered. The bodies are `ScreenerBondPageResponse` and `ScreenerFacetsResponse` (with `latestTradeAgeDays` and `stale` from `DataAge`, decision 0016), `ScreenerBondDetailResponse` and `ScreenerVolumesResponse` (sections 20.12, 20.13): every property present, `null` without a source; a notch is its label and a volume period its wire name; `ScreenerFacets.Totals.ratedAtLeastA` is written as `ratedAOrBetter` |
| `screener.adapter.web` | `ScreenerQueryParser` | `parseBondList(query)` gives a `BondListQuery` (`ScreenerFilters` and `ScreenerListOptions`), `parsePosition(query)` a `PositionQuery` (`ScreenerFilters`, sort, order and volume period, by the list's rules; `groupBy`, `group`, `pageToken` and any other list parameter refused, decision 0025) and `parseFacets(query)` a `FacetsQuery` (`ScreenerFilters` and `issuerSearch`, `null` or at most 64 characters), from the raw query as a map of each name to its values in the order sent. De-duplicates repeated values; refuses unknown names, a list parameter sent to the facets, values outside the allow-lists, numbers off the grid, out of range or with more than two decimals, reversed ranges, two values of a single-valued parameter, and values over their counts or lengths (the parsing rules of section 20.7) by throwing `ApiProblemException` with `INVALID_REQUEST` (`400`), whose detail names at most a parameter of this API and never a value. Decodes `group` with `IssuerGroupKey`; leaves `pageToken` undecoded for the list use case, an empty one becoming `null` (the first page). Stateless |
| `screener.domain` | `ScreenerListOptions` (record) | The validated list parameters with defaults applied: `sort` (`rating`), `order` (the sort's default order), `volumePeriod` (`1M`), `groupByIssuer`, `group` (a decoded `IssuerGroupKey` or `null`) and `pageToken` (as sent, at most `MAX_PAGE_TOKEN_LENGTH`, which is `PageToken.MAX_LENGTH`, 1,024 characters, or `null`); refuses `group` with `groupByIssuer`. `DEFAULT` is the first page with no list parameter. Built by `ScreenerQueryParser`; `ListScreenerBonds` takes it with the `ScreenerFilters` |
| `screener.adapter.web` | `ScreenerRequestObserver` | A filter between `SecurityHeadersFilter` and `ScreenerOriginFilter`, only when the read routes are on: the request's `correlationId`, the request log line and the metrics of section 20.10, from the final status, the holder's load attempts and the controller's `ScreenerRequestDetails`; a metric or observer failure is logged and ignored (section 23.8) |
| `screener.adapter.web` | `ScreenerRequestDetails` (record, package-private) | The mode, sort, active filter count and page size the controller stores in the request for the observer; wire names and counts only |
| `lambda` | `ReadApiHandler` | The read function's entry point: a warm-up event goes to `ScreenerWarmUp`, every other event to the API Gateway proxy (section 20.10). The event is read up to Lambda's 6 MB limit and parsed strictly: a repeated member or trailing content is not a warm-up. Anything that is not exactly the one-member object reaches the proxy byte for byte. `ScreenerWarmUp` comes from the started application context through the servlet context |
| `shared.application` | `Metric` | Gains `SCREENER_REQUEST`, `SCREENER_LATENCY` and `SCREENER_COPY_LOAD` |
| `shared.adapter.web` | `ProblemType` | Gains `FORBIDDEN` (403); never inferred from a framework status |
| `shared.adapter.web` | `ProblemDetailFactory` | Takes a problem's `correlationId` from the logging context when the request has one (section 20.10), otherwise from the `IdSupplier` |
| `shared.adapter.web` | `RequestWithoutContentType` | The request without its content type and character set, for a problem written before `RequestCharsetFilter` has checked them; moved out of `RequestCharsetFilter` |

Configuration:

| Setting | Default | Production |
|---|---|---|
| `SCREENER_ORIGIN_SECRETS` (`data-processing.screener.origin-secrets`) | none: without it the read function fails to start when read routes are on | generated by `infra/persistent` (section 20.10); never written into the repository |
| `screener_origin_secret_generations` (Terraform, `infra/persistent`) | `["1"]` | changed only by the rotation runbook |
| Copy lifetime | 60 minutes for requests, 55 minutes for the warm-up; constants in `ScreenerCopyHolder` | requirement values (G2 review) |
| Warm-up schedule (Terraform, `infra/application`) | `rate(5 minutes)` | requirement value (G2 review) |
| `screener_throttle` (Terraform, `infra/application`) | 10 per second, burst 20, on each screener route | requirement value (G2 review); the stage's `read_throttle` stays 20, burst 40 |
| `enable_screener_triggers` (Terraform, `infra/application`) | `true` | set by the deploy workflow: `false` in the first apply of the deploy that introduces the screener, `true` after promotion (section 23.6) |
| `spring.flyway.postgresql.transactional-lock` (migration context) | `false` | fixed; required by the concurrent index builds (section 22.1) |

Tests (`docs/engineering/testing-strategy.md`):

- New: U-SCR-01 to U-SCR-16, I-SCR-01 to I-SCR-14, I-SCR-15a, I-SCR-15b, I-DB-05 to I-DB-07, I-ADM-07a to I-ADM-07c, S-06 and S-07.
- Extended: I-READ-06 and I-OPS-05.
- Decision 0016: new U-SCR-22 to U-SCR-26 and I-SCR-18; extended U-SCR-07, U-SCR-18, U-SCR-19, U-SCR-21 and I-READ-06.
- Decision 0020: new U-SCR-29 to U-SCR-31 and I-SCR-19; extended U-SCR-07, U-SCR-14, U-SCR-18, I-SCR-15a, I-SCR-16 and I-READ-06 (section 24.11).
- Decisions 0024 and 0025: new U-SCR-32 to U-SCR-40, I-SCR-20, I-SCR-21 and S-08; extended U-SCR-07, I-SCR-15a, I-SCR-15b, I-ADM-07c, I-OPS-05 and I-READ-06.
- `FunctionRolesIT` runs the load statements as `processing_reader`.
- `SecuritiesSchemaIT` checks the V12–V14 indexes against section 22.1.

### 20.12 Screener bond details

Agreed (2026-12-18, decision 0014). `GET /v1/screener/bonds/{isin}` answers one bond of the screener's universe for the site's bond page. It has the screener's origin check, throttle (10 per second, burst 20), cache header and problem handling (section 20.10), and its own request log route `bond` and alarms.

**Request.** The path ISIN is 12 letters or digits, read in upper case; anything else is a `400` naming `isin`. `quantity`, the only parameter, is a whole number from 1 to 10,000 written without sign or leading zero, default 1, at most one value. Any other parameter is a `400`. An ISIN that is not a row of the serving copy (section 20.6) is a `404` `NOT_FOUND`: the page shows only bonds the screener lists.

**Sources.** The row comes from the serving copy, read once. Four statements on the ISIN then read, in one read-only `REPEATABLE READ` transaction with a 5-second statement timeout (`JdbcBondDetailSource`): the security's `allotment_date`, `original_face_value`, `asset_coverage_basis` and `asset_coverage_value`; its collateral assets in recording order; its cash flows of `source_category = 'SCHEDULE'` (with `record_date` since decision 0020); and, since decision 0020, the `security_yields` row of `(isin, bond.lastTrade.tradeDate, 'BSE')` by primary key. The yield row is read per request, so it can be newer than the copy's `ytm` on the list, by at most the copy's hour. Since decision 0024 the first statement also reads the fields of decision 0022 (section 15.3) and a fourth reads the security's guarantees (`security_guarantees` by `isin`, on its unique index, in `first_recorded_at` then `id` order). The response is served whether or not the copy reloaded; the database read happens on every request that misses the edge cache. Decision 0016 adds no statement: the outstanding face value and purchase sums come from these reads and the copy's row, the price age and thin-trading flag from the row alone.

**Response.** Every property is present; a value without a source is `null`.

| Property | Value |
|---|---|
| `latestTradeDate`, `asOfDate` | the serving copy's, as in section 20.7 |
| `volumePeriod` | `1M`, the period of `bond.tradedVolume` |
| `bond` | the row, in the list's shape (section 20.7) |
| `lastTradeAgeDays`, `priceStale` | decision 0016: the data age (section 20.6) of `bond.lastTrade.tradeDate`: whole calendar days to `asOfDate`, never negative, and whether that is more than 7. `null` only without a last trade date, which a row of the universe always has |
| `thinlyTraded` | decision 0016: `true` exactly when the bond's traded volume for `3M` (section 20.6, the window `(latestTradeDate − 3 months, latestTradeDate]`, the `3M` entry of `trading.periods`) is 0; never `null`. The window ends on `latestTradeDate`, which the webapp names in its sentence |
| `outstandingFaceValue` | decision 0016: `{value, basis, changedOn}`, the face value of one bond on `asOfDate` (below); `null` when no rule gives one |
| `issueDate` | `allotment_date` |
| `securityCover` | `{value, basis}` from `asset_coverage_value` (as a `Percent`) and `asset_coverage_basis`; `null` when neither is stored |
| `collateralAssets` | `{assetType, description, remarks}` per stored asset; empty when the row's backing is `UNSECURED`, so an unsecured bond never shows an asset |
| `trading` | `issuerBondCount`: the copy's rows with the same issuer name, matured bonds included (`null` without a name); `periods`: for `1W`, `1M`, `3M` and `6M`, the bond's traded units and the sum over those rows (`issuer`, `null` without a name) |
| `cashFlows` | the table below |
| `yieldToMaturity` | decision 0020: the yield record of the last trade date (below); never `null` |
| `names` | decision 0024: `{bondName, bseShortName, formerIssuerNames}`: `security_name`, the row's BSE short name (section 20.6) and the former issuer names in order, an empty list without one |
| `issuer` | decision 0024: `{cin, sharesListed, nature, industry}`: `issuer_cin`; `sharesListed`, the row's (section 20.6); `issuer_nature`; `industry` `{macro, sector, industry, basicIndustry}` from the four stored levels, each `null` without a value |
| `issue` | decision 0024: `{mode, scheduledOpeningDate, scheduledClosingDate, actualClosingDate}` from `issue_mode` and the three subscription dates |
| `tax` | decision 0024: `{taxFree, incomeTaxSection}`: `taxFree` is `true` when the row's tax treatment (section 20.6) is `TAX_FREE`, `false` when `TAXABLE` and `null` when `NOT_KNOWN`; the section as stored |
| `guarantee` | decision 0024: `{status, guarantors}`: `guarantee_status` as stored, and one `{kind, name, nature, percent, details}` per stored guarantee (below) |
| `redemption` | decision 0024: `{type, defaulted, callOption, putOption}`: `redemption_type`, `defaulted_redemption`, and each option's terms `{firstDate, firstDatePassed, dates, deadline, notice, priceBasis}` (below) or `null` |

**Cash-flow table.** Only scheduled entries are used: NSDL's `SCHEDULE` amounts are per bond, while its `INTEREST` category is in another unit and is never shown. `CashFlowScheduler` works the table out, so the site does no arithmetic:

1. Entries with the same event type (trimmed, case ignored) and due date are one payment: the one recorded last counts. Entries without a due date are dropped.
2. Payments sort by due date, then interest, partial redemption, full redemption, other.
3. The kind comes from the event type: `Interest` is `INTEREST`, `Partial Redemption` is `PARTIAL_REDEMPTION`, any other type naming a redemption is `FULL_REDEMPTION`, anything else `OTHER`.
4. A face value is followed from `original_face_value` through every payment, past ones included: a partial redemption sets it to the entry's `new_face_value`, a full redemption to 0. Principal is 0 for interest, the drop in face value for a partial redemption and the remaining face value for a full one. It is unknown when a face value or `new_face_value` is missing, or a redemption would repay nothing or raise the face value (a redemption NSDL moved to another date stays stored under its old date too; see tech-debt).
5. Each payment's `perBond` holds `total` (the stored amount), `principal` and `interest` = total − principal. When the principal is unknown, larger than the total, or the kind is `OTHER`, only `total` is given; with no stored amount, all three are `null`.
6. Only payments due after `asOfDate` are listed. `forQuantity` is `perBond` times `quantity`, exact. `totalPerBond` and `totalForQuantity` sum each part over the listed payments; a part is `null` when any payment's part is `null`. With no payment, every total is 0.
7. The table's `FaceValueAtAsOf` (decision 0016) records, for the redemptions due on or before `asOfDate`: `partialValue`, the face value followed through the partial redemptions alone, in date order, with every full redemption left out (`null` when a partial one lost it, step 4); `lastPartialOn`, the due date of the last partial redemption, or none; and `fullRedemptionOn`, the due date of the last full redemption, or none. It is worked out in the same pass; the table itself, which lists only payments after `asOfDate`, does not change.

**Outstanding face value** (decision 0016, AC-1). `OutstandingFaceValue.resolve(faceValueAtAsOf, matured, originalFaceValue, lastTradeFaceValue)` takes the first rule that gives a value; `matured` is the copy row's flag (section 20.6: a redemption date before the as-of date). Every value is one bond's, in rupees, exact as stored.

| Rule | `value` | `basis` | `changedOn` |
|---|---|---|---|
| 1. A full redemption is due on or before `asOfDate` and the row is matured (guard, owner answer G2-R2) | 0 | `FULL_REDEMPTION` | that full redemption's due date |
| 2. A partial redemption is due on or before `asOfDate` and `partialValue` is known and not negative | `partialValue`: the last partial redemption's `new_face_value` | `PARTIAL_REDEMPTION` | `lastPartialOn` |
| 3. No partial redemption is due on or before `asOfDate` and `original_face_value` is stored | `original_face_value` | `ORIGINAL_FACE_VALUE` | `null` |
| 4. `bond.lastTrade.faceValue` is stored (the BSE bhavcopy `FACE VALUE` of the latest summary; an earlier summary never fills it, section 20.6) | that face value | `LAST_TRADE` | `null` |
| 5. None of these | `outstandingFaceValue` is `null` | | |

- Only the `SCHEDULE` list is followed, as for the table: its `new_face_value` is per bond. Rule 2 follows the face value through every partial redemption in date order, so it is the latest one's `new_face_value`.
- A partial redemption due on or before `asOfDate` without a `new_face_value`, or with a negative one (the column has no sign check), makes `partialValue` unknown. `original_face_value` is then known to be out of date, so rule 3 does not apply and rule 4 or 5 does: the bhavcopy face value, else `null` (owner, G2 answer OQ-1). A negative stored `original_face_value` or `bond.lastTrade.faceValue` is passed over too, so rule 3 or 4 does not apply (the database refuses both, so this only guards the rule). `value` is so never negative, as the read OpenAPI's `minimum: 0` says.
- `basis` names which rule gave the value. It is not the internal field-source map of section 20.1, which stays unexposed; the property is not called `source` because no screener response names a source (U-SCR-07).
- **Guard on a full redemption (owner answer G2-R2).** A full redemption due on or before `asOfDate` gives 0 only for a matured row. For a row that is not matured (its redemption date is on or after the as-of date, or not stored), such as one whose full redemption NSDL moved to a later date while the old entry stays stored, the full redemption is passed over: it is treated as if it were not on record, and the chain goes on. A partial redemption due before it still applies (rule 2); without one, rule 3, 4 or 5 applies. The table of future payments is unchanged by the guard. A full redemption due exactly on the as-of date is passed over too, since the row is not yet matured; that bond's redemption payment is no longer in the table (it lists payments after `asOfDate`), but its face value stays.
- A matured bond with no full redemption on record (NSDL never sent it) takes rule 2, 3 or 4: its face value after its partial redemptions, as issued, or the exchange's figure, never 0. The webapp shows that value with its basis line, together with the matured sentence chosen by `bond.matured`.
- A partial redemption NSDL moved to another date stays stored under its old date too (tech debt), so rule 2 can apply one too early. This is accepted (requirement assumption); `changedOn` shows the date used. A matured row with a stale full-redemption date still reads 0, which is right for a matured bond; only `changedOn` may show the old date.
- A matured bond keeps its values: rule 1 gives 0 when a full redemption is on record, and the purchase sums are still worked out (owner, G2 answers Q1 and R2). The webapp says it may no longer trade, chosen by `bond.matured` alone; the `FULL_REDEMPTION` basis now implies `matured`.
- `original_face_value` is mapped from NSDL's `issuePrice` (mapping contract), which is not the face value of a bond issued at a discount or a premium; rule 3 then gives the issue price (tech debt).
- The value can differ from the row's `structure` (section 20.6): a `PART_REPAYMENT` bond before its first partial redemption, or with partial redemptions only in the `INTEREST` list, takes rule 3 or 4. The response does not reconcile them, and the webapp compares nothing.
- A difference between NSDL's face value and the bhavcopy's is not shown (tech debt).

**Purchase sums** (decision 0016, AC-2). `PurchaseSums.of(closePrice, table)` adds four properties to `cashFlows`, exact, never rounded:

| Property | Value | `null` when |
|---|---|---|
| `youPay` | `bond.lastTrade.closePrice` × `quantity`: the last close price, with no accrued interest, so the webapp labels it "about" | there is no close price |
| `youReceive` | `totalForQuantity.total`: the payments on record that are still due | that total is `null`, or `payments` is empty (no future payment on record is an unknown total, not a total of 0; owner, G2 answer OQ-2) |
| `youEarn` | `youReceive` − `youPay`, negative when you get back less than you pay | either is `null` |
| `youGetBack` | `{comparedWithYouPay, by}`: `MORE`, `LESS` or `SAME` by the sign of `youEarn`, and `by` its absolute value, so the webapp states the difference without comparing or negating | `youEarn` is `null` |

**Components (decision 0016).** All in `screener.domain` unless named, pure and unit-tested without a database:

- `CashFlowTable` gains `faceValueAtAsOf`, a `FaceValueAtAsOf(partialValue, lastPartialOn, fullRedemptionOn)` record (step 7); `CashFlowScheduler.schedule` fills it in its existing loop.
- `OutstandingFaceValue(value, basis, changedOn)` with `resolve(...)` (the rules above), and the enum `FaceValueBasis` (`PARTIAL_REDEMPTION`, `FULL_REDEMPTION`, `ORIGINAL_FACE_VALUE`, `LAST_TRADE`).
- `PurchaseSums(youPay, youReceive, youEarn, youGetBack)` with `of(closePrice, table)`; `youGetBack` is `GetBack(comparedWithYouPay, by)` with the enum `Comparison` (`MORE`, `LESS`, `SAME`).
- `DataAge` (section 20.11).
- `BondDetail` gains `lastTradeAge` (`DataAge`, nullable), `thinlyTraded`, `outstandingFaceValue` (nullable) and `purchase`; `GetScreenerBondDetail` (`screener.application`) builds them from the copy's row and the one read; `ScreenerBondDetailResponse` (`screener.adapter.web`) writes them.

**Yield to maturity** (decision 0020). `yieldToMaturity` (`ScreenerBondYield`) is the stored record of section 24 for `bond.lastTrade.tradeDate`, read by the fourth statement:

| Property | Value |
|---|---|
| `status` | `AVAILABLE` when the headline `xirr.reason` is `null`, otherwise `UNAVAILABLE`, so the webapp picks its template by an enum |
| `reason` | `xirr.reason` |
| `priceDate` | `bond.lastTrade.tradeDate` (the summary the record belongs to) |
| `priceAgeDays` | `lastTradeAgeDays` (section 20.6), repeated here so the yield's age reads with it |
| `settlementDate` | `settlement_date` (section 24.2) |
| `cleanPrice`, `accruedInterest`, `dirtyPrice`, `vwapPrice` | as stored, rupees for one bond: `cleanPrice` the close price as the bhavcopy gave it, or, since decision 0028, the close price less `accruedInterest` when `priceBasis` is `DIRTY` or `ACCRETED` (section 24.4); `accruedInterest` and `vwapPrice` rounded to paise (scale 2); `dirtyPrice` = `cleanPrice` + `accruedInterest` exactly. `accruedInterest` may be negative (ex-interest, section 24.4). Every value is sent with its stored scale, at most 2 decimal places for a bhavcopy price |
| `streetYieldCompounding` | `street_yield_compounding`: `MONTHLY`, `QUARTERLY`, `HALF_YEARLY` or `YEARLY`, how often the street yield compounds (section 24.5; yearly for zero-coupon and cumulative bonds); `null` when no street yield was attempted. It is not the payout frequency `bond.interestFrequency` |
| `xirr`, `streetYield`, `vwapYield` | each a `ScreenerYieldFigure` as in section 20.7; `streetYield.reason` may also be `IRREGULAR_SCHEDULE` |
| `calculationVersion`, `computedAt` | as stored |
| `priceBasis`, `priceBasisSource` | decision 0028, read OpenAPI 1.10.0: `price_basis` (`CLEAN`, `DIRTY`, `ACCRETED`) and `price_basis_source` (`SOURCE`, `INFERRED`, `DEFAULT`) as stored (section 26.4); both `null` on a calculation version 1 record |

With `CALCULATION_ERROR` (section 24.7): `status` `UNAVAILABLE`, every figure `null` with that reason, the stored dates and prices as stored, the rest `null`. Without a record (`NOT_YET_COMPUTED`): `status` `UNAVAILABLE`, `reason` and each figure's reason `NOT_YET_COMPUTED`, `priceDate` and `priceAgeDays` as above, every other property `null` (`priceBasis` and `priceBasisSource` included). Read OpenAPI 1.10.0 (decision 0028, task D-4 of the yield-price-basis plan) adds the two basis properties; its schema text is in section 26.7. "You pay" (decision 0016) stays at the close price without accrued interest. `GetScreenerBondDetail` builds `BondYield` (`screener.domain`) from the row; `ScreenerBondDetailResponse` writes it, with `percent` worked out when written.

Read OpenAPI 1.8.0 (written whole, YAML and JSON twin, by task D-4b, which serves it after task D-4a's read plumbing) adds, besides the `sort` value `ytm`:

```yaml
ScreenerYieldReason:
  type: string
  enum: [NO_PRICE, MATURED, NO_CASH_FLOWS, MISSING_FUTURE_AMOUNTS, INCONSISTENT_SCHEDULE,
         IRREGULAR_SCHEDULE, NOT_CONVERGED, OUT_OF_RANGE, CALCULATION_ERROR, NOT_YET_COMPUTED]
ScreenerYieldCompounding:
  type: string
  enum: [MONTHLY, QUARTERLY, HALF_YEARLY, YEARLY]
ScreenerYieldFigure:
  type: object
  required: [value, percent, reason]
  properties:
    value: { type: [number, 'null'], description: Decimal yield, 12 decimal places, as stored }
    percent: { type: [number, 'null'], description: "value × 100 rounded half up to 2 decimals (a tie rounds away from zero)" }
    reason: { oneOf: [ { $ref: '#/components/schemas/ScreenerYieldReason' }, { type: 'null' } ] }
ScreenerBondYield:
  type: object
  required: [status, reason, priceDate, priceAgeDays, settlementDate, cleanPrice, accruedInterest,
             dirtyPrice, vwapPrice, streetYieldCompounding, xirr, streetYield, vwapYield, calculationVersion, computedAt]
  properties:
    status: { type: string, enum: [AVAILABLE, UNAVAILABLE] }
    reason: { oneOf: [ { $ref: '#/components/schemas/ScreenerYieldReason' }, { type: 'null' } ] }
    priceDate: { type: [string, 'null'], format: date }
    priceAgeDays: { type: [integer, 'null'], minimum: 0 }
    settlementDate: { type: [string, 'null'], format: date }
    cleanPrice: { type: [number, 'null'], minimum: 0 }
    accruedInterest: { type: [number, 'null'] }
    dirtyPrice: { type: [number, 'null'] }
    vwapPrice: { type: [number, 'null'], minimum: 0 }
    streetYieldCompounding: { oneOf: [ { $ref: '#/components/schemas/ScreenerYieldCompounding' }, { type: 'null' } ] }
    xirr: { $ref: '#/components/schemas/ScreenerYieldFigure' }
    streetYield: { $ref: '#/components/schemas/ScreenerYieldFigure' }
    vwapYield: { $ref: '#/components/schemas/ScreenerYieldFigure' }
    calculationVersion: { type: [integer, 'null'], minimum: 1 }
    computedAt: { type: [string, 'null'], format: date-time }
```

`ScreenerBond` gains the required `ytm` (`ScreenerYieldFigure`), and `ScreenerBondDetail` the required `yieldToMaturity` (`ScreenerBondYield`). The webapp keeps a byte-for-byte copy and resyncs after the merge (bond-screener-web LLD section 5).

**Listed shares and tax treatment** (decision 0024) are the row's values (section 20.6), so the details, the list and the filters never disagree.

**Guarantors** (decision 0024, requirement AC-6). Each stored guarantee gives `kind` from its nature, trimmed and with case ignored: `Corporate` is `CORPORATE`; `Government`, or `Goverment` as NSDL spells it, is `GOVERNMENT`; `Personal` is `PERSONAL`; anything else, or none, is `OTHER`. `percent` is the stored decimal. `name` (`guaranteed_by`), `nature` (the stored text) and `details` (`other_details`) are sent only for `CORPORATE` and `GOVERNMENT`; for `PERSONAL` and `OTHER` all three are `null`, because they may name a person (owner answer 4: companies and governments only), and the kind already says what the site shows. An entry without a nature is therefore sent as `OTHER` without its text, even when its details name a government or a company: four profiled bonds, three naming a government (two "… GUARANTEE BY GOV OF ANDHRA PRADESH …", one "GOVT. OF INDIA GUARANTEED") and one a company (tech debt). Guarantors are listed in recording order.

**Option terms** (decision 0024). `OptionTerms.of` reads an option's four stored texts:

- A text or piece is meaningful when, trimmed, it is not blank, `-`, `N.A.`, `N.A`, `NA`, `Nil` or `Not Applicable` (case ignored). The option is on record when its deadline text or its notice text is meaningful, or one of the first three pieces of its dates text, split at `;`, is (owner answer of 2026-12-21). NSDL's dates text holds the dates in its first three pieces and a remark after them, so `NA;NA;NA;As per Term Sheet` with `NA` deadline and notice is not on record (eight put options of one issuer in the profiled files). A price basis alone (`discount`, such as `Premium`) does not put an option on record. Otherwise the option is `null`. Of the 808 profiled bonds, 49 options are on record under this rule.
- On record, it is `{firstDate, firstDatePassed, dates, deadline, notice, priceBasis}`: `firstDate` and `firstDatePassed` (below) and the four texts as stored.
- `firstDate` is `OptionDates.firstStated(deadline)`. It finds every date the text states in these forms: day, month and four-digit year as numbers separated twice by the same one of `.`, `/` or `-` (day first: `16.03.2027`, `12/03/2027`; `16.03/2027` states no date); ISO `2027-03-16`; an English month name or its three-letter abbreviation with a day (with or without `st`, `nd`, `rd`, `th`) and a four-digit year, in either order, with an optional comma (`May 18, 2027`, `9th September 2027`, `16 September 2028`); case ignored. It is that date when the text states exactly one distinct valid calendar date. It is `null` when the text states none, two or more different ones (`23/10/2026  23/11/2026`), an impossible one (`31/02/2027`), a date with a two-digit year (`07-AUG-24`), or only a year (`2027`). A phrase such as "At the end of 36 Months" or "66 months from allotment" never gives a date. The dates and notice texts are not read for it: they can hold a reference date that is not the option's (`66 MONTHS FROM DATE OF ALLOTMENT. EX AUG 07, 2024`).
- Golden cases from the profiled files (U-SCR-33): `16.03.2027`, `12/03/2027`, `May 18, 2027`, `16 September 2028`, `March 25, 2027 and quarterly thereafter.` (2027-03-25), `9th September 2027 and any anniversary thereafter, Regulatory call, Tax call …` (2027-09-09), `Holder will have an one time Put option at the end of 2 years and 2 days 10th August 2026 …` (2026-08-10) and `… i.e. any date on or after September 25, 2031, the Bank shall have the option,` (2031-09-25) give a date; `23/10/2026  23/11/2026`, `30/08/2026  30/09/2026`, `2027`, `As per term sheet`, `As set out in the DTD`, `At the end of 36 Months` and `Any date after the expiry of the 12  months …` give `null`.
- `firstDatePassed` (owner answer of 2026-12-21) is `true` when `firstDate` is before the response's `asOfDate`, `false` when on or after it, and `null` without a `firstDate`, so the site compares no date. Of the eight profiled options with a first date, one had passed on 2026-12-21 (`INE918K07PJ0`'s put, 2026-08-10).
- Both rules run when the response is written, from the stored text and the copy's as-of date, so they never disagree with the text and change with the as-of date without a reprocess.
- **The option flag beside the yield** belongs to this feature's web task W-2 (bond-screener-web decision 0018), not to `bond-yield`: the site words it from `firstDate`, `firstDatePassed` and whether the option is `null`, beside the yield figure and in the redemption terms. `security_yields` is unchanged and the yield stays to maturity (`bond-yield`'s HLD).

**Response limits.** The response carries yields only in `bond.ytm` and `yieldToMaturity` (decision 0020), and no accrued interest outside `yieldToMaturity`, internal field-source map, storage location or source URL, and no name, nature text or details of a guarantor other than a company or a government.

### 20.13 Screener volume series

Agreed (2026-12-18, decision 0015). `GET /v1/screener/bonds/{isin}/volumes` answers the traded volume of a bond of the screener's universe, or of all its issuer's bonds, in bars for the site's liquidity chart. It has the screener's origin check, throttle (10 per second, burst 20), cache header and problem handling (section 20.10), and its own request log route `volumes` and alarms.

**Request.** The path ISIN is read as in section 20.12. `scope` is `BOND` (default) or `ISSUER`; `period` is a volume period of at least a week, `1W` or `1M` to `12M` (default `3M`; the list's `1D` is refused); `bucket` is `DAY` (default), `WEEK` or `MONTH`; `from`, `to`, `minUnits` and `maxUnits` are those of decision 0018, below. Each is written exactly so, at most one value; anything else, and any other parameter, is a `400` naming at most the parameter. An ISIN that is not a row of the serving copy is a `404` `NOT_FOUND`, and so is `ISSUER` for a row without an issuer name.

**Window and bonds.** A period's window runs from the day after its exclusive start (section 20.6) to the copy's anchor date; chosen days give the window below. The bonds are the row alone, or every row of the copy with the same issuer name, matured bonds included (as `trading` in section 20.12).

**Chosen days and range (decision 0018).** `from` and `to` (`yyyy-MM-dd`) choose the days instead of `period`; `from` after `to`, or either with `period`, is a `400`. `VolumeWindow` moves them into the twelve months held, ending at the anchor date; without `to` the last day is the anchor date, and without `from` the first is the day after three months before the last; a `from` after the anchor date without `to` gives the anchor date alone. `minUnits` and `maxUnits` (0 to 999,999,999,999, no leading zero; `minUnits` not above `maxUnits`) give the reader's range: each bar's `inRange` is whether its units are above 0 and within it, and `range` carries `min`, `max`, `barsInRange` and `barCount` (all the bars); both are `null` without it. The response's `lastDay` closes the window and `period` is `null` for chosen days.

**Sources.** Two statements, in one read-only `REPEATABLE READ` transaction with a 5-second statement timeout (`JdbcVolumeSource`), read the window's BSE summaries: the market days, every distinct `trade_date` with `exchange_name = 'BSE'`, found one at a time on the `(trade_date, exchange_name, isin)` index; and the chosen bonds' `traded_volume` summed per day. A summary without a volume adds nothing.

**Bars.** `VolumeSeries` works the series out, so the site only draws it:

1. A bar holds the market days of one day, one week from Monday to Sunday, or one calendar month, and is listed only when it holds a market day. A market day the chosen bonds did not trade adds 0.
2. A bar's `units` is the exact sum over its market days; `firstDay` and `lastDay` are its first and last market day. `totalUnits` sums every bar.
3. `heightPercent` is a bar's units times 100 divided by the tallest bar's, rounded down, and 0 when no bar has units. It is the only rounded value and is for drawing.
4. `band` is the 25th and 75th percentile of the bars' units by nearest rank (the value at rank ⌈p × n / 100⌉ of the ascending units), each with its height; `null` without bars.

**Liquidity statistics** (decision 0016, AC-6 as amended at G2). `LiquidityStatistics.of(volumes)` reads the same market days and units per day as the bars, so it covers the request's scope and period whatever the bucket. A market day is traded when the chosen bonds' units on it are above 0; for `ISSUER` that is when any of the issuer's bonds traded, since units are never negative (the bhavcopy contract's `nonNegative` rule). The counts start at the window's first traded day, so a bond first listed or first traded inside the window is not counted as idle before it (owner, G2 answer Q2):

1. `firstTradedDay`: the first traded market day of the window, or `null` when none traded.
2. `marketDays`: the window's market days from `firstTradedDay` on; when nothing traded, all the window's market days.
3. `daysTraded`: the traded market days (unaffected: none comes before `firstTradedDay`).
4. `longestNoTradeDays`: the most consecutive market days without a trade from `firstTradedDay` on, counted in market days; a run still open on the window's last market day counts. 0 when every such market day traded. When nothing traded, all the window's market days (equal to `marketDays`).
5. `lastTradedDay`: the last traded market day, or `null` when none traded.

Counts are whole numbers; nothing is rounded. `DatedVolumeSeries` gains `statistics`; `GetScreenerVolumes` builds it from the `DailyVolumes` it already reads, so no statement is added, and `ScreenerVolumesResponse` writes it.

**Response.** `latestTradeDate` (the anchor date), `asOfDate`, `scope`, `period`, `bucket`, `firstDay` and `lastDay` (the window's first and last calendar days), `bondCount`, `totalUnits`, `bars` (each with `inRange`), `band`, `range` and `statistics` (`{firstTradedDay, marketDays, daysTraded, longestNoTradeDays, lastTradedDay}`, decision 0016). Every property is present.

### 20.14 Screener bond position

Agreed (2026-12-20, decision 0025). `GET /v1/screener/bonds/{isin}/position` answers where a bond of the screener's copy stands in the list for given filters and sort, for the site's Previous and Next. It has the screener's origin check, throttle (10 per second, burst 20), cache header and problem handling (section 20.10), and its own request log route `position` and alarms.

**Request.** The path ISIN is read as in section 20.12. The query takes every filter parameter of section 20.7 and the list parameters `sort`, `order` and `volumePeriod`, parsed by the list's rules (allow-lists, caps, defaults, two values of a single-valued parameter refused), with every sort the list has. `groupBy`, `group`, `pageToken` and any other parameter are a `400` naming at most the parameter: Previous and Next move through the flat list, even when the reader came from issuer groups (owner answer 6). An ISIN that is not a row of the serving copy is a `404` `NOT_FOUND`.

**Computation.** `BondPosition.of` makes one pass over the copy's rows with the list's `ScreenerBondMatcher` (at the copy's as-of date) and the list's comparator for the sort, order and volume period (`ScreenerSort.comparator`):

1. A row that fails the matcher is skipped; every other row adds 1 to `total`.
2. A matching row that the comparator puts before the bond adds 1 to a count, and is the previous bond when it compares after the one held so far.
3. A matching row the comparator puts after the bond is the next bond when it compares before the one held so far.
4. When the bond itself matches, `position` is the count plus 1; otherwise `position`, `previous` and `next` are `null`.

The comparator ends on the ISIN, so only the bond compares equal to itself. The pass is `O(n)` comparisons with no sort and no allocation per row; no database is read. `total` is the count the list pages through and the facets' `totals.matching` for the same filters, from the same copy.

**Response.**

```json
{
  "latestTradeDate": "2026-12-18",
  "asOfDate": "2026-12-20",
  "isin": "INE831R08076",
  "position": 3,
  "total": 779,
  "previous": { "isin": "INE020B08BU9", "issuerName": "REC LIMITED" },
  "next": { "isin": "INE296A07TH8", "issuerName": "BAJAJ FINANCE LIMITED" }
}
```

Every property is present. `previous` is `null` at position 1 and `next` at the last position; `issuerName` is `null` for a row without one. The two dates are the serving copy's.

**Consistency with list pages.** A position and a list page served by execution environments whose copies were loaded at different moments can disagree, as two list pages can (section 20.7, "Effect of a refresh between pages"). Each answer is consistent within its own copy.

## 21. Operational defaults

Agreed 2026-10-02.

| Item | Value |
|---|---|
| Schema migrations | Flyway SQL migrations in the repository, applied by a dedicated migration Lambda that the deployment workflow invokes before the new code version takes traffic; both schemas share one migration history |
| Retry delay | 1 minute before attempt 2, 5 minutes before attempt 3 (three total attempts, temporary failures only) |
| Attempt time limit | 15 minutes (the worker Lambda timeout); the queue visibility timeout is 16 minutes so a crashed invocation's message becomes visible again |
| Exhausted attempts | Job `FAILED`; message moves to a dead-letter queue with 14-day retention; later jobs in the same ordering group are released |
| Internal file-processing queue and DLQ | SQS FIFO, created and owned by this service's Terraform. The external security-details queue remains supplied (section 14.2) |
| Outbox dispatch | Attempted immediately after the creating transaction commits, when no older pending event exists in the same ordering group; a sweeper Lambda runs once a day at 22:00 IST and delivers anything still pending, in order (changed from every minute 2026-10-11). Failed sends retry indefinitely, preserving the original event. Each failure sets an exponential backoff, starting at 10 seconds and doubling to a cap of 5 minutes (start fixed 2026-10-03), before the event may be sent again; since the sweeper became daily (decision 0002), the next attempt is in practice the next 22:00 run |
| Expired or missing upstream object | Job `FAILED` with `SOURCE_NOT_FOUND`, no automatic retry; the fetch-service artifact bucket expires objects after 30 days, so replay beyond that window requires a new fetch run. Within it, the reprocess command (section 25) admits a stored manifest again under the current contracts |

### 21.1 Retention and backups

Agreed 2026-10-02. Accepted business data in `securities_data` is retained indefinitely.

| Data | Location | Retention |
|---|---|---|
| Canonical run files | Processing-service S3 bucket | Indefinite |
| `ingestion_requests`, `processing_runs`, `source_files` | PostgreSQL | Indefinite (business rows reference the job ID) |
| `rejected_records`, `validation_issues` | PostgreSQL | 1 year, then deleted by a weekly scheduled cleanup |
| Delivered `outbox_events` | PostgreSQL | Deleted 30 days after successful delivery; undelivered events are never purged |

After the one-year cleanup a job still reports its stored `errorCount` and counts, while the error preview and error list return no entries; the rejected records remain in the run's canonical file. RDS automated daily backups are retained for 7 days with deletion protection enabled. The instance was deleted by hand on 2026-11-02, leaving the manual snapshot `data-processing-service-final`; since 2026-12-12 the persistent root creates the instance by restoring that snapshot (its data and Flyway history), and a later change to the snapshot never replaces the instance ([infra README](../../infra/README.md#persistent-resources)).

### 21.2 Deployment sizing and network layout

Revised 2026-10-02 for the Lambda runtime (section 23).

| Component | Value |
|---|---|
| Compute | AWS Lambda, Java, arm64, 1024 MB, SnapStart enabled; no always-on compute |
| API | One API Gateway HTTP API with custom domain `processing.kagent.app` |
| Database | RDS PostgreSQL 16, `db.t4g.micro`, 20 GB gp3 storage, single availability zone |
| Network | One shared VPC `10.20.0.0/16` across two availability zones, one public and one private subnet in each |
| NAT gateway | None by default; processing uses VPC endpoints for AWS APIs |
| Load balancers | None |

Accepted trade-off: a single-zone database and single-zone interface endpoints mean an outage in that zone stops the service until it recovers; data is protected by the daily backups. The shared VPC, subnets, and endpoints belong to the `cloud-platform-network` repository. Fetch Lambdas run outside this VPC because they call public data sources.

## 22. Table definitions

Derived from the agreed decisions above (2026-10-02); the Flyway migrations implement exactly these. All timestamps are `TIMESTAMPTZ`; ISIN and other text columns are `TEXT`; unbounded numerics are `NUMERIC` without declared scale. Origin-reference columns (`source_request_id`, `source_file`, `source_location`) replace the earlier `canonical_record_id` (section 17.5); `source_location` is a CSV record number or a JSONPath.

### 22.1 `securities_data`

```sql
CREATE TABLE securities_data.securities (
  isin                   TEXT PRIMARY KEY,
  issuer_name            TEXT,
  issuer_ownership_type  TEXT,
  instrument_type        TEXT,
  allotment_date         DATE,
  redemption_date        DATE,
  original_face_value    NUMERIC CHECK (original_face_value >= 0),
  collateral_status      TEXT,
  asset_coverage_basis   TEXT,
  asset_coverage_value   NUMERIC,
  asset_coverage_unit    TEXT CHECK (asset_coverage_unit = 'PERCENT'),
  coupon_rate_value      NUMERIC,
  coupon_rate_unit       TEXT CHECK (coupon_rate_unit = 'PERCENT'),
  coupon_rate_source     TEXT CHECK (coupon_rate_source IN ('BSE_BHAVCOPY', 'NSDL')),  -- V7
  coupon_rate_trade_date DATE,                                                      -- V7
  details_request_count  INTEGER NOT NULL DEFAULT 0 CHECK (details_request_count >= 0),  -- V8
  details_requested_at   TIMESTAMPTZ,                                                -- V8
  total_issue_size       NUMERIC CHECK (total_issue_size >= 0),                      -- V11
  seniority_repayment    TEXT,                                                       -- V11
  coupon_type            TEXT,
  listing_status         TEXT,
  -- V16 (decision 0022): the bond page fields of section 15.3, all TEXT except the three
  -- subscription dates (DATE): security_name, former_issuer_name_1..3, issuer_cin, issuer_nature,
  -- industry_macro, industry_sector, industry, industry_basic, issue_mode, tax_free,
  -- income_tax_section, subscription_opening_date, subscription_scheduled_closing_date,
  -- subscription_actual_closing_date, guarantee_status, redemption_type, defaulted_redemption,
  -- call_option_dates, call_option_deadline, call_option_notice, call_option_price_basis,
  -- put_option_dates, put_option_deadline, put_option_notice, put_option_price_basis
  field_sources          JSONB NOT NULL DEFAULT '{}',
  created_at             TIMESTAMPTZ NOT NULL,
  updated_at             TIMESTAMPTZ NOT NULL
);

CREATE TABLE securities_data.security_daily_market_summaries (
  isin              TEXT NOT NULL REFERENCES securities_data.securities(isin) ON DELETE RESTRICT,
  trade_date        DATE NOT NULL,
  exchange_name     TEXT NOT NULL,
  security_code     TEXT,
  open_price        NUMERIC CHECK (open_price >= 0),
  high_price        NUMERIC CHECK (high_price >= 0),
  low_price         NUMERIC CHECK (low_price >= 0),
  close_price       NUMERIC CHECK (close_price >= 0),
  traded_volume     NUMERIC CHECK (traded_volume >= 0 AND traded_volume = trunc(traded_volume)),
  number_of_trades  NUMERIC CHECK (number_of_trades >= 0 AND number_of_trades = trunc(number_of_trades)),
  turnover          NUMERIC CHECK (turnover >= 0),
  face_value        NUMERIC CHECK (face_value >= 0),
  security_short_name TEXT,                             -- V16 (decision 0023): BSE sc_name, trimmed
  source_request_id UUID NOT NULL,
  source_file       TEXT NOT NULL,
  source_location   TEXT NOT NULL,
  created_at        TIMESTAMPTZ NOT NULL,
  updated_at        TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (isin, trade_date, exchange_name)
);
CREATE INDEX ON securities_data.security_daily_market_summaries (trade_date, exchange_name, isin);
-- V12 (decision 0011): the screener's latest-trade and volume-window reads, index only
CREATE INDEX CONCURRENTLY IF NOT EXISTS security_daily_market_summaries_bse_by_isin
  ON securities_data.security_daily_market_summaries (isin, trade_date DESC)
  INCLUDE (close_price, face_value, traded_volume, security_code)
  WHERE exchange_name = 'BSE';
```

The five append-only tables share one pattern: UUID `id` primary key, `isin` foreign key with `ON DELETE RESTRICT`, the agreed business columns (all nullable), the three origin-reference columns, `first_recorded_at`, and one unique index over ISIN plus every business column declared `NULLS NOT DISTINCT` so empty values compare equal (section 13.4). Inserts use `ON CONFLICT DO NOTHING`.

| Table | Business columns in the unique index |
|---|---|
| `security_cash_flows` | `event_type`, `record_date DATE`, `due_date DATE`, `amount_payable NUMERIC`, `payment_date DATE`, `new_face_value NUMERIC`, and since V9 `source_category TEXT NOT NULL DEFAULT 'SCHEDULE'` (`SCHEDULE` or `INTEREST`, not in the unique index; decision 0007); V10 deleted the interest cash flows stored without an amount (decision 0009) |
| `security_listings` | `exchange_name`, `listing_date DATE` |
| `security_ratings` | `source_category` (`CURRENT`/`EARLIER`, NOT NULL), `rating_agency_name`, `rating`, `outlook`, `rating_action`, `rating_date DATE`, `rating_change_date DATE`, `verification_date DATE` |
| `security_collateral_assets` | `asset_type`, `collateral_description`, `remarks` |
| `security_guarantees` (V16, decision 0022) | `guaranteed_by`, `guarantee_nature`, `other_details`, `guarantee_percent NUMERIC CHECK (guarantee_percent >= 0)` |

The unique index leads with `isin`, so lookups by ISIN use it and no separate index on `isin` is needed. `NUMERIC` equality treats `89400` and `89400.00` as the same value, satisfying the normalized-comparison rule.

Migrations V13 and V14 (decision 0011) add two more indexes for the screener copy's load statements of section 20.9; V12 is the summaries index above. Each is justified there; an index on current ratings was considered and dropped, because the ratings sort now runs once per load, not once per request.

```sql
-- V13
CREATE INDEX CONCURRENTLY IF NOT EXISTS security_cash_flows_interest_by_due_date
  ON securities_data.security_cash_flows (isin, due_date)
  WHERE upper(btrim(event_type)) = 'INTEREST' AND due_date IS NOT NULL;
-- V14
CREATE INDEX CONCURRENTLY IF NOT EXISTS security_cash_flows_partial_redemptions
  ON securities_data.security_cash_flows (isin)
  WHERE upper(btrim(event_type)) = 'PARTIAL REDEMPTION';
```

How V12 to V14 are applied (G2 review; repair chosen at G3 review, 2026-11-28):

- **One script per index.** Each script has a script configuration file (`V12__….sql.conf`) setting `executeInTransaction=false`, because `CREATE INDEX CONCURRENTLY` cannot run in a transaction. Each uses `IF NOT EXISTS`, so re-running a script after a repair skips an index that was built. Concurrent builds let the worker keep writing to the tables while each index is built; the previous release keeps reading. They are additive.
- **No transactional advisory lock.** The migration context sets `spring.flyway.postgresql.transactional-lock: false`. With Flyway's default transactional advisory lock, the lock is held in an open transaction. A concurrent index build waits for every older transaction to end, including that one, so the build would wait until the function timed out. Flyway then takes a session-level advisory lock instead, which still keeps two migrations from running at once. `I-DB-05` runs the three scripts under a hard timeout and fails if a build blocks.
- **Invalid-index check.** A concurrent build that fails (for example on a deadlock, a cancelled statement or a timeout) leaves an `INVALID` index behind. Before and after `migrate`, the migration function queries `pg_index` for any index of `securities_data` or `data_processing` with `indisvalid = false`. When it finds one it fails the invocation, naming the index, and the deploy stops before the live aliases move (section 23.6). Found before `migrate`, nothing is migrated: an index left invalid before Flyway recorded its script (the function timed out or was terminated mid-build) would otherwise be skipped by `IF NOT EXISTS` and its script recorded as applied, so repair could never rebuild it. Stopped first, the script stays pending and the repair below rebuilds it. `I-DB-05` proves the check passes after clean builds, and `I-DB-06` that an invalid index fails it.
- **Repair mode.** The migration function accepts `{"repair": true}`. It is invoked only by the deploy workflow when its manual run has the `repair_screener_indexes` input set, never from a workstation.
  1. It runs Flyway `validate` and refuses, changing nothing, unless every finding is a failed V12, V13 or V14 entry or a pending migration. Flyway `repair` would also realign the checksum of an edited applied migration or mark a missing one deleted, which would hide a change to a frozen migration; such a finding (`CHECKSUM_MISMATCH`, for example) fails the invocation with "Repair refused: …" and needs a decision of its own.
  2. It drops, with `DROP INDEX CONCURRENTLY IF EXISTS`, each of the three V12–V14 indexes that is `INVALID`. No other index is touched, and a valid index is never dropped.
  3. It runs Flyway `repair`, which removes the failed script's entry from the schema history, if there is one. It fails the invocation if `repair` removed any other entry or aligned or deleted any; its response and log name the removed and aligned versions (`removedMigrations=…`, `alignedMigrations=…`).
  4. The workflow's normal `migrate` then runs the scripts again: `IF NOT EXISTS` skips the indexes that were built and rebuilds the dropped one, and the check runs again.

  `I-DB-07` proves this sequence, and records how Flyway's history shows the failed non-transactional script before and after `repair`: the failed build leaves one `flyway_schema_history` row for its version with `success = false`; Flyway would refuse every later `migrate` with "Validate failed: … Detected failed migration to version 12 (…)", and the migration function stops even earlier, at its check before `migrate`, changing nothing; `repair` deletes that row, and the next `migrate` writes it again with `success = true`. Applied migrations are never edited, and no repair migration is needed.
- **Runbook.** The deploy stops at its migration step, and the migration function's log shows one of:
  - "Migration V12__…sql failed" (or V13, V14) with a cancelled statement, a deadlock or a timeout: the build failed and Flyway recorded it as failed;
  - "Invalid index before migration, nothing migrated: securities_data.…": a deploy after a failed build, whether Flyway recorded the failure or the function timed out or was terminated before it could; nothing was migrated, so the script is still failed or pending;
  - "Migration left an invalid index: securities_data.…": the check after `migrate` found an `INVALID` index;
  - "Validate failed: … Detected failed migration to version 12" (or 13, 14): a failed entry whose index is not invalid (for example, an operator dropped it).

  For either invalid-index message, first check that no build of that index is still running. A timed-out invocation can leave its database session running `CREATE INDEX CONCURRENTLY`, and while it runs the index shows as `INVALID`. Look in `pg_stat_progress_create_index` (its `index_relid`) and `pg_stat_activity`. If a build is running, wait for it to finish, or end it with `pg_terminate_backend`, then rerun the deploy without repair: a finished build leaves the index valid, and the scripts carry on with `IF NOT EXISTS`; an ended one leaves it invalid, and the next deploy reports it again with no build running. Use repair only when no build is running: its `DROP INDEX CONCURRENTLY` waits behind a running build, so the repair could time out too and leave a second orphaned session. The migration function does not detect a running build itself ([tech debt](../plans/tech-debt.md)). The advisory-lock message below is the same situation seen by Flyway. A `DROP INDEX CONCURRENTLY` left running by an earlier repair that timed out also blocks the next build or repair, and it shows only in `pg_stat_activity`, never in `pg_stat_progress_create_index`. This query finds both kinds of session:

  ```sql
  SELECT pid, state, now() - query_start AS running_for, left(query, 120) AS statement
  FROM pg_stat_activity
  WHERE query ILIKE '%INDEX CONCURRENTLY%' AND pid <> pg_backend_pid();
  ```

  With no build running, rerun the deploy workflow by hand (Actions, Deploy, Run workflow on `main`) with `repair_screener_indexes` checked. Its log shows `repaired droppedIndexes=… removedMigrations=… alignedMigrations=none` and then `applied migrations=…`; the aliases move only after both. If the build fails again, look for a long-running worker job holding an old transaction (below), then retry. An `INVALID` index outside V12–V14 is never dropped by repair: the check keeps failing and names it, and it needs a decision of its own. "Repair refused: …" means the history needs more than removing failed V12–V14 entries, such as an edited applied migration; do not repair it by hand.

  "Number of retries exceeded while attempting to acquire PostgreSQL advisory lock": a timed-out invocation can leave its database session running, still building an index and holding Flyway's session-level advisory lock. Find it in `pg_stat_activity` with the query above (and its build in `pg_stat_progress_create_index`); wait for it to end, or end it with `pg_terminate_backend`, then rerun the deploy without repair. A build ended this way leaves an invalid index, which the next deploy reports as above; with no build running, the repair handles it.
- **Waits.** A concurrent build waits for transactions older than it to end, so a long worker job can delay it. The migration function's 5-minute timeout (section 23.1) bounds the wait; a timed-out build is the failure case above.

Migration V15 (decision 0020) adds the yield records of section 24 and the recompute function's login role (section 23.5). A plain transactional script: the table is new and empty, so no concurrent build is needed.

```sql
CREATE TABLE securities_data.security_yields (
  isin                 TEXT NOT NULL,
  trade_date           DATE NOT NULL,
  exchange_name        TEXT NOT NULL,
  calculation_version  INTEGER NOT NULL CHECK (calculation_version >= 1),
  settlement_date      DATE NOT NULL,
  clean_price          NUMERIC CHECK (clean_price >= 0),
  accrued_interest     NUMERIC CHECK (scale(accrued_interest) <= 2),
  dirty_price          NUMERIC,
  vwap_price           NUMERIC CHECK (vwap_price >= 0 AND scale(vwap_price) <= 2),
  street_yield_compounding TEXT CHECK (street_yield_compounding IN
                         ('MONTHLY', 'QUARTERLY', 'HALF_YEARLY', 'YEARLY')),
  xirr                 NUMERIC,
  xirr_reason          TEXT CHECK (xirr_reason IN ('NO_PRICE', 'MATURED', 'NO_CASH_FLOWS',
                         'MISSING_FUTURE_AMOUNTS', 'INCONSISTENT_SCHEDULE', 'NOT_CONVERGED',
                         'OUT_OF_RANGE', 'CALCULATION_ERROR')),
  street_yield         NUMERIC,
  street_yield_reason  TEXT CHECK (street_yield_reason IN ('NO_PRICE', 'MATURED', 'NO_CASH_FLOWS',
                         'MISSING_FUTURE_AMOUNTS', 'INCONSISTENT_SCHEDULE', 'IRREGULAR_SCHEDULE',
                         'NOT_CONVERGED', 'OUT_OF_RANGE', 'CALCULATION_ERROR')),
  vwap_yield           NUMERIC,
  vwap_yield_reason    TEXT CHECK (vwap_yield_reason IN ('NO_PRICE', 'MATURED', 'NO_CASH_FLOWS',
                         'MISSING_FUTURE_AMOUNTS', 'INCONSISTENT_SCHEDULE', 'NOT_CONVERGED',
                         'OUT_OF_RANGE', 'CALCULATION_ERROR')),
  computed_at          TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (isin, trade_date, exchange_name),
  FOREIGN KEY (isin, trade_date, exchange_name)
    REFERENCES securities_data.security_daily_market_summaries (isin, trade_date, exchange_name)
    ON DELETE RESTRICT,
  CHECK (dirty_price IS NULL OR clean_price IS NULL OR accrued_interest IS NULL
         OR dirty_price = clean_price + accrued_interest),
  CHECK (xirr IS NOT NULL OR xirr_reason IS NOT NULL),
  CHECK (xirr IS NULL OR xirr_reason IS NULL OR xirr_reason = 'OUT_OF_RANGE'),
  CHECK (street_yield IS NOT NULL OR street_yield_reason IS NOT NULL),
  CHECK (street_yield IS NULL OR street_yield_reason IS NULL OR street_yield_reason = 'OUT_OF_RANGE'),
  CHECK (vwap_yield IS NOT NULL OR vwap_yield_reason IS NOT NULL),
  CHECK (vwap_yield IS NULL OR vwap_yield_reason IS NULL OR vwap_yield_reason = 'OUT_OF_RANGE')
);
GRANT SELECT, INSERT, UPDATE ON securities_data.security_yields TO processing_worker;
GRANT SELECT ON securities_data.security_yields TO processing_reader;

-- The yield recompute function's role (section 23.5), created as V5 creates the others.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'processing_yield_recompute') THEN
    CREATE ROLE processing_yield_recompute LOGIN;
  END IF;
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'rds_iam') THEN
    GRANT rds_iam TO processing_yield_recompute;
  END IF;
END
$$;
GRANT USAGE ON SCHEMA securities_data TO processing_yield_recompute;
GRANT SELECT ON securities_data.securities, securities_data.security_daily_market_summaries,
  securities_data.security_cash_flows TO processing_yield_recompute;
-- FOR UPDATE needs UPDATE on at least one column; the code never updates.
GRANT UPDATE (updated_at) ON securities_data.securities TO processing_yield_recompute;
GRANT SELECT, INSERT, UPDATE ON securities_data.security_yields TO processing_yield_recompute;
```

Migration V17 (decisions 0027 and 0028) adds `security_reported_trade_summaries`, `security_price_bases` and the columns `price_basis` and `price_basis_source` of `security_yields`, with their grants; its script is in section 26.2.

`NOT_YET_COMPUTED` is never stored: it is the absence of a row. A figure is stored with its value and no reason, with its value and `OUT_OF_RANGE`, with `OUT_OF_RANGE` and no value (a root beyond the search bracket, section 24.6), or without a value and with any other reason. The primary key serves every read (the copy's probe, the details read, the upsert); no other index. At about 450 rows a trade day the table stays small.

The covering summaries index holds one entry per BSE summary. At the assumed worst case of section 20.9 (2.5 million summaries) it is of the same order of size as the table, which the 20 GB of storage in section 21.2 allows; at today's volume it is small.

Migration V16 (decisions 0022, 0023 and 0026), applied after V15, is one ordinary transactional script, additive only:

```sql
ALTER TABLE securities_data.securities
  ADD COLUMN security_name TEXT, ADD COLUMN former_issuer_name_1 TEXT,
  ADD COLUMN former_issuer_name_2 TEXT, ADD COLUMN former_issuer_name_3 TEXT,
  ADD COLUMN issuer_cin TEXT, ADD COLUMN issuer_nature TEXT,
  ADD COLUMN industry_macro TEXT, ADD COLUMN industry_sector TEXT,
  ADD COLUMN industry TEXT, ADD COLUMN industry_basic TEXT,
  ADD COLUMN issue_mode TEXT, ADD COLUMN tax_free TEXT, ADD COLUMN income_tax_section TEXT,
  ADD COLUMN subscription_opening_date DATE, ADD COLUMN subscription_scheduled_closing_date DATE,
  ADD COLUMN subscription_actual_closing_date DATE, ADD COLUMN guarantee_status TEXT,
  ADD COLUMN redemption_type TEXT, ADD COLUMN defaulted_redemption TEXT,
  ADD COLUMN call_option_dates TEXT, ADD COLUMN call_option_deadline TEXT,
  ADD COLUMN call_option_notice TEXT, ADD COLUMN call_option_price_basis TEXT,
  ADD COLUMN put_option_dates TEXT, ADD COLUMN put_option_deadline TEXT,
  ADD COLUMN put_option_notice TEXT, ADD COLUMN put_option_price_basis TEXT;
ALTER TABLE securities_data.security_daily_market_summaries ADD COLUMN security_short_name TEXT;
CREATE TABLE securities_data.security_guarantees (
  id                UUID PRIMARY KEY,
  isin              TEXT NOT NULL REFERENCES securities_data.securities(isin) ON DELETE RESTRICT,
  guaranteed_by     TEXT,
  guarantee_nature  TEXT,
  other_details     TEXT,
  guarantee_percent NUMERIC CHECK (guarantee_percent >= 0),
  source_request_id UUID NOT NULL,
  source_file       TEXT NOT NULL,
  source_location   TEXT NOT NULL,
  first_recorded_at TIMESTAMPTZ NOT NULL
);
CREATE UNIQUE INDEX security_guarantees_identity ON securities_data.security_guarantees
  (isin, guaranteed_by, guarantee_nature, other_details, guarantee_percent) NULLS NOT DISTINCT;
GRANT SELECT, INSERT ON securities_data.security_guarantees TO processing_worker;
GRANT SELECT ON securities_data.security_guarantees TO processing_reader;
-- the processing_reprocess login role of section 23.5, created and granted in the V5 pattern
```

Implemented as `V16__store_bond_page_data.sql` (task D-1a, 2026-12-22); I-DB-08 proves on a database at V15 with rows that no table file or row changes.

- Every added column is nullable without a default, so PostgreSQL 16 changes only the catalogue and rewrites no row, the 2.5 million summaries included. The `ALTER TABLE`s take a short exclusive lock on each table and wait behind any open worker transaction on it; the deploy rule for the contract bumps (no job of either dataset queued, section 25.5) keeps that wait short. Because the script locks two tables in one transaction, a write that touches both in the other order (a summary insert checks its security's key) can deadlock with it; PostgreSQL then aborts one of the two. If it aborts V16, nothing of it is applied, the migration function fails and the deploy stops before the aliases move; rerun the deploy with no job running. Found by I-DB-05 on 2026-12-22 (task D-1a), which therefore runs only V12 to V14 beside its writer.
- The previous release keeps running against the new schema: it names its columns, ignores the new ones and never reads the new table (decision 0001).
- The table is new and empty, so its unique index is built in the same transaction, without `CONCURRENTLY`.
- No index is added for the screener: the new columns of `securities` are read by statement 1's existing per-security read, and the short name by its latest-summary read (section 20.9).

### 22.2 `data_processing`

```sql
CREATE TABLE data_processing.ingestion_requests (
  id                        UUID PRIMARY KEY,              -- API jobId
  idempotency_key           TEXT NOT NULL UNIQUE,
  payload_hash              TEXT NOT NULL,                 -- detects key reuse with a different payload (409)
  dataset_urn               TEXT NOT NULL,
  subject                   TEXT NOT NULL,                 -- exchange/BSE/trade-date/2026-01-01 or isin/INE...
  ordering_group            TEXT NOT NULL,                 -- trade-date:{date} or isin:{isin}
  acceptance_sequence       BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
  event_source              TEXT NOT NULL,
  event_id                  TEXT NOT NULL,
  run_id                    TEXT NOT NULL,
  inputs                    JSONB NOT NULL,
  manifest_bucket           TEXT NOT NULL,
  manifest_key              TEXT NOT NULL,
  manifest_version_id       TEXT,
  dataset_fingerprint       TEXT NOT NULL,
  submission_event          JSONB NOT NULL,                -- immutable admission evidence
  source_contract_id        TEXT NOT NULL,
  source_contract_version   TEXT NOT NULL,
  source_contract_hash      TEXT NOT NULL,
  mapping_contract_id       TEXT NOT NULL,
  mapping_contract_version  TEXT NOT NULL,
  mapping_contract_hash     TEXT NOT NULL,
  status                    TEXT NOT NULL CHECK (status IN
    ('QUEUED','PROCESSING','RETRY_PENDING','COMPLETED','COMPLETED_WITH_ERRORS','FAILED')),
  attempt_count             INTEGER NOT NULL DEFAULT 0,
  counts                    JSONB,
  error_count               INTEGER NOT NULL DEFAULT 0,
  submitted_at              TIMESTAMPTZ NOT NULL,
  started_at                TIMESTAMPTZ,
  completed_at              TIMESTAMPTZ,
  UNIQUE (event_source, event_id)
);
CREATE INDEX ON data_processing.ingestion_requests (ordering_group, acceptance_sequence);

CREATE TABLE data_processing.processing_runs (
  id                    UUID PRIMARY KEY,
  ingestion_request_id  UUID NOT NULL REFERENCES data_processing.ingestion_requests(id),
  attempt_number        INTEGER NOT NULL,
  status                TEXT NOT NULL CHECK (status IN ('RUNNING','SUCCEEDED','FAILED_TEMPORARY','FAILED_PERMANENT')),
  failure_code          TEXT,
  failure_detail        TEXT,
  canonical_object_key  TEXT,
  started_at            TIMESTAMPTZ NOT NULL,
  completed_at          TIMESTAMPTZ,
  UNIQUE (ingestion_request_id, attempt_number)
);

CREATE TABLE data_processing.source_files (
  id                    UUID PRIMARY KEY,
  ingestion_request_id  UUID NOT NULL REFERENCES data_processing.ingestion_requests(id),
  fetch_job_id          TEXT,
  bucket                TEXT NOT NULL,
  object_key            TEXT NOT NULL,
  file_name             TEXT NOT NULL,                     -- basename; the only part exposed publicly
  format                TEXT NOT NULL,
  sha256                TEXT NOT NULL,
  size_bytes            BIGINT NOT NULL,
  last_modified         TIMESTAMPTZ,
  version_id            TEXT,
  UNIQUE (ingestion_request_id, bucket, object_key)
);

CREATE TABLE data_processing.rejected_records (
  id                 UUID PRIMARY KEY,
  processing_run_id  UUID NOT NULL REFERENCES data_processing.processing_runs(id) ON DELETE CASCADE,
  source_file_id     UUID REFERENCES data_processing.source_files(id),
  isin               TEXT,
  record_number      INTEGER,                              -- CSV
  json_path          TEXT,                                 -- JSON
  disposition        TEXT NOT NULL,                        -- QUARANTINED_INVALID, QUARANTINED_SUPERSEDED, FIELD_REJECTED, ...
  record             JSONB NOT NULL,                       -- the full canonical record, raw values included
  created_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE data_processing.validation_issues (
  id                   UUID PRIMARY KEY,                   -- API errorId
  processing_run_id    UUID NOT NULL REFERENCES data_processing.processing_runs(id) ON DELETE CASCADE,
  rejected_record_id   UUID REFERENCES data_processing.rejected_records(id) ON DELETE CASCADE,
  sequence_number      BIGINT NOT NULL,                    -- deterministic order within the run; cursor basis
  code                 TEXT NOT NULL,
  isin                 TEXT,
  source_file_name     TEXT,
  record_number        INTEGER,
  field                TEXT,
  json_path            TEXT,
  raw_value            JSONB,
  message              TEXT NOT NULL,
  action_taken         TEXT,
  created_at           TIMESTAMPTZ NOT NULL,
  UNIQUE (processing_run_id, sequence_number)
);
CREATE INDEX ON data_processing.validation_issues (processing_run_id, isin, sequence_number);
CREATE INDEX ON data_processing.validation_issues (created_at);   -- one-year cleanup
CREATE INDEX ON data_processing.rejected_records (processing_run_id);
CREATE INDEX ON data_processing.rejected_records (created_at);     -- one-year cleanup
CREATE INDEX ON data_processing.rejected_records (source_file_id);
CREATE INDEX ON data_processing.validation_issues (rejected_record_id);  -- cascade deletes

CREATE TABLE data_processing.outbox_events (
  id               UUID PRIMARY KEY,                       -- CloudEvent id for security-details events
  destination      TEXT NOT NULL CHECK (destination IN ('FILE_PROCESSING','SECURITY_DETAILS')),
  message_group    TEXT,
  ordering_key     BIGINT,                                 -- acceptance_sequence for FILE_PROCESSING
  payload          JSONB NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('PENDING','DELIVERED')),
  attempt_count    INTEGER NOT NULL DEFAULT 0,
  next_attempt_at  TIMESTAMPTZ NOT NULL,
  last_error       TEXT,
  created_at       TIMESTAMPTZ NOT NULL,
  delivered_at     TIMESTAMPTZ
);
CREATE INDEX ON data_processing.outbox_events (status, next_attempt_at) WHERE status = 'PENDING';
```

The final applicable attempt for public error review is the run with the highest `attempt_number` of a request. Business tables carry `source_request_id` without a cross-schema foreign key, so retention cleanup in `data_processing` never blocks or cascades into accepted data.

## 23. Serverless runtime architecture

Agreed 2026-10-02. The service runs on AWS Lambda and API Gateway instead of ECS Fargate and load balancers, to remove always-on compute cost and to process bursts in parallel. Processing rules, contracts, tables, and API shapes are unchanged.

### 23.1 Functions

One build artifact (a single Java application) is deployed as seven Lambda functions (six before decision 0020) that differ only in their handler and settings (the seventh, source reprocess, since decision 0026). All run in the private subnets of the shared VPC, on arm64 with SnapStart.

| Function | Trigger | Responsibility | Timeout | Concurrency |
|---|---|---|---|---|
| Read API | API Gateway HTTP API, `GET` routes; and an EventBridge rule every 5 minutes with the screener warm-up event (section 20.10) | The six public read endpoints of section 20, the two screener endpoints of sections 20.7 and 20.8 (served from the in-memory screener copy of section 20.9), and the read API's documentation at `/docs` only (`API_READ_ROUTES=true`). Its handler is `ReadApiHandler` (the screener's warm-up entry point, D11); the submission function keeps `ApiGatewayHandler` | 29 seconds | Reserved 10 |
| Submission API | API Gateway HTTP API, `POST` route | `POST /v1/event-ingestions` only (`API_SUBMISSION_ROUTES=true`) | 29 seconds | Reserved 5 |
| Worker | SQS FIFO processing queue, batch size 1 | Runs one job: source reading, stage 1, stage 2, publication | 15 minutes | Maximum 10 through the event source mapping |
| Outbox sweeper | EventBridge schedule, daily at 22:00 IST | Delivers pending outbox events in order; fails jobs stuck beyond their attempt limit | 1 minute | 1 |
| Retention | EventBridge schedule, weekly on Sunday at 03:00 IST | The cleanup in section 21.1 | 5 minutes | 1 |
| Yield recompute (decision 0020) | None: invoked by hand through the `recompute-yields.yml` workflow (section 24.8) | Recomputes every stored yield, resumably, as `processing_yield_recompute` | 15 minutes | Reserved 1 |
| Migration | Invoked by the deployment workflow | Runs Flyway | 5 minutes | 1 |
| Source reprocess (decision 0026) | Invoked only by the owner's manual workflow `reprocess-sources.yml`; no trigger | Admits stored jobs again under the current contracts, and lists the ISINs to fetch again (section 25). Its handler is `SourceReprocessHandler` | 5 minutes | Reserved 1 |

The artifact is one zip with the compiled classes at its root and the dependencies under `lib/`; CI loads each handler class from it before uploading it. Initialization is SnapStart-safe. A function starts its application context while it initializes, and SnapStart runs that once, when a version is published, then restores every execution environment from the snapshot. So nothing made during initialization may be reused after a restore as if it were new:

- No database connection is opened: the pool opens its one connection on first use (minimum idle 0, no connection checked at startup).
- No migration runs at startup. The migration function migrates only when invoked, so publishing its version changes no schema.
- IDs come from `UUID.randomUUID`, whose `SecureRandom` the Lambda Java runtime keeps unique across restored environments; no other random source is used in this service's code.
- Times are read from the clock at each use, never kept from startup.

### 23.2 API Gateway and access

- One HTTP API with the custom domain `processing.kagent.app`.
- The six read `GET` routes, and the five screener routes `GET /v1/screener/bonds`, `GET /v1/screener/facets`, `GET /v1/screener/bonds/{isin}` (decision 0014), `GET /v1/screener/bonds/{isin}/volumes` (decision 0015) and `GET /v1/screener/bonds/{isin}/position` (decision 0025), have no authorizer and are integrated with the read API function; `POST /v1/event-ingestions` is integrated with the submission function. The public, unauthenticated code therefore runs with a database role that can only read and an IAM role with no AWS permissions beyond its logs and network interfaces (least privilege, agreed 2026-10-06). Each function turns on only its own routes, and both settings default to off, so neither function can serve the other's routes even if misrouted, and a function deployed without the setting serves nothing.
- The read API's documentation is public too (agreed 2026-10-11): `GET /docs` serves a Swagger UI page and `GET /docs/openapi.yaml` the read OpenAPI document, with the page's script and style sheet at `GET /docs/initializer.js`, `GET /docs/swagger-ui.css` and `GET /docs/swagger-ui-bundle.js`. These five routes have no authorizer and go to the read API function. Only these fixed files are served, all from the deployed package, so the document always describes the deployed API. No other packaged file is served: Spring's default static file handlers are off. Each file carries an entity tag of its content and `Cache-Control: no-cache`, so a browser revalidates it and gets `304` until a deployment changes it. They are not API operations and are not listed in the read OpenAPI document. The submission API's document is not published.
- Every response carries `X-Content-Type-Options: nosniff` and `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`. The documentation pages are the one exception: under `/docs` the policy is `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'`, so Swagger UI may load its own files and call the API from this origin but nothing from elsewhere. A problem response never quotes the request: a framework-detected error gets a fixed explanation that names at most a parameter. Query and path values are length-capped (ISIN and filters 64 characters, page tokens 1,024) and dates limited to the years 1900 to 9999 before any use. The screener routes use their own allow-lists and caps (section 20.7): search text 64 characters, at most 20 issuer values of up to 256 characters each, group keys and page tokens 1,024, and any unknown parameter is refused.
- The screener routes are reached by browsers only through the bond screener's CloudFront distribution, same-origin, so no route sends CORS headers. The read function refuses a screener request without the CloudFront origin secret with `403` before any other work (section 20.10). Each screener route has its own throttle of 10 per second, burst 20; the other read routes keep the stage's 20, burst 40, and all read routes share the read function's reserved concurrency of 10, so a saturated screener can make the other read routes see `429`s (accepted risk).
- `POST /v1/event-ingestions` uses AWS IAM authorization. The fetch service's delivery Lambda signs the request with SigV4; its role is granted `execute-api:Invoke` on that route only. An unsigned or unauthorized request is rejected by API Gateway with `403` before reaching the application. This replaces "reachable only through an internal load balancer".
- The request and response bodies of the submission API are unchanged. The only change for the fetch service is signing the request and calling the API Gateway hostname.
- API Gateway throttling protects the public read routes and the small database. AWS WAF cannot be attached to an HTTP API; a per-IP limit for the screener, deferred in v1, would be a WAF rule on the webapp's CloudFront distribution (section 20.10).

### 23.3 Queue, ordering, and retries

- The processing queue stays SQS FIFO with the message group set to the ordering group (`trade-date:{date}` or `isin:{isin}`). SQS delivers one message per group at a time, so jobs within a group run in order while different groups run in parallel.
- On a temporary failure the worker records the failed run, sets the message's visibility timeout to the agreed delay (1 minute, then 5 minutes), and reports failure. The group stays blocked until that message is processed, which preserves ordering through retries.
- On the third failed attempt the worker marks the job `FAILED` and reports failure; the queue's redrive policy (`maxReceiveCount` 3) moves the message to the dead-letter queue and the group continues.
- If an invocation dies without recording anything (crash or timeout), the message reappears after the visibility timeout and the next invocation starts a new run. The sweeper marks a job `FAILED` when it is still non-terminal after its third run has exceeded the attempt time limit. Since 2026-10-11 the sweeper runs once a day at 22:00 IST (decision 0002), so a job past either limit in this section is failed at the next run, up to about 25 hours after it stopped progressing.
- Agreed 2026-10-03: the processing queue and its dead-letter queue belong to this service and keep `maxReceiveCount` 3. A receive can end before an attempt is recorded (the database unreachable at the claim, or an invocation dying before it commits), so a message can reach the dead-letter queue while its job still waits to retry. The sweeper therefore also fails any job that has stayed `QUEUED`, `PROCESSING`, or `RETRY_PENDING` past a time limit, whatever its attempt count, so no job waits forever. Decided 2026-10-05: the limit is one hour without progress, where progress is the job's submission or any run's start or end. The final-attempt rule waits the 16-minute visibility timeout after the final run's start, not the 15-minute Lambda timeout, so a live run is never failed. A run still recorded as running ends as a temporary failure with `ATTEMPT_ABANDONED`, which the job's error list shows; a job failed before any attempt has no run and so reports no error. Accepted trade-off: a job queued behind slow jobs of its own ordering group makes no progress while it waits, so a group whose earlier jobs together take over an hour can have a waiting job failed.
- Content failures are terminal on first occurrence: the worker records the outcome and acknowledges the message.

### 23.4 Outbox without a polling loop

A Lambda cannot run a background loop. After a transaction that created outbox events commits, the same invocation sends them to SQS before returning, provided no older pending event exists for the same ordering group; otherwise it leaves them for the sweeper. A failed send never fails the request: the `202` (or the job result) stands and the sweeper delivers the event at its next daily run, at 22:00 IST; until then later events in the same ordering group wait behind it. A failed sweep is retried twice by Lambda. One sweep makes at most 500 sends within a 30-second budget; anything it cannot send waits for the next day's run and keeps the `OldestPendingOutboxAge` alarm raised. FIFO deduplication uses the outbox event ID, so a send repeated by both paths is delivered once.

### 23.5 Database connections

Each Lambda execution environment holds one database connection. With API concurrency 10, worker concurrency 10, the scheduled functions, the yield recompute (reserved 1, decision 0020) and the source reprocess (reserved 1, decision 0026), the service uses at most about 27 connections, within the limit of a `db.t4g.micro`. RDS Proxy is not used. Raising concurrency requires revisiting this limit.

No function holds a database password (agreed 2026-10-06). Each function logs in as a database role of its own with RDS IAM authentication: each function's IAM role is allowed `rds-db:connect` as that database role only, and the pool signs a fresh 15-minute token as the password of each connection it opens, locally and never during initialization, so a SnapStart snapshot holds none. Least privilege (agreed 2026-10-06): migration V5 creates one login role per function, grants each `rds_iam` (which disables password login), and grants each only the statements its code runs, table by table:

| Role | Function | Privileges |
|---|---|---|
| `processing_reader` | Public read routes | `SELECT` on eight of the ten `securities_data` tables: `securities`, `security_daily_market_summaries`, `security_cash_flows`, `security_listings`, `security_ratings`, `security_collateral_assets`, `security_yields` (since V15, decision 0020) and `security_guarantees` (since V16, decision 0022); not on `security_reported_trade_summaries` or `security_price_bases` (V17, decisions 0027 and 0028), which no read route reads and on `ingestion_requests`, `processing_runs`, `source_files` and `validation_issues`; never `rejected_records`, which holds raw source rows |
| `processing_submission` | `POST /v1/event-ingestions` | `SELECT`, `INSERT` on `ingestion_requests`; `SELECT`, `INSERT`, `UPDATE` on `outbox_events` |
| `processing_worker` | Worker | `SELECT`, `INSERT`, `UPDATE` on `security_yields` (V15), `security_reported_trade_summaries` and `security_price_bases` (V17); `SELECT`, `UPDATE` on `ingestion_requests`; `SELECT`, `INSERT`, `UPDATE` on `processing_runs`, `outbox_events`, `securities` and `security_daily_market_summaries`; `SELECT`, `INSERT` on `source_files` and the four collection tables (an `ON CONFLICT` target reads its columns); `INSERT` on `rejected_records` and `validation_issues` |
| `processing_yield_recompute` | Yield recompute (V15, decision 0020) | `SELECT` on `securities`, `security_daily_market_summaries` and `security_cash_flows`; `UPDATE (updated_at)` on `securities`, which only its row lock needs (`FOR UPDATE` requires `UPDATE` on a column; the code never updates); `SELECT`, `INSERT`, `UPDATE` on `security_yields`; since V17 `SELECT` on `security_reported_trade_summaries` and `SELECT`, `INSERT`, `UPDATE` on `security_price_bases`. Nothing in `data_processing` |
| `processing_sweeper` | Outbox sweeper | `SELECT`, `UPDATE` on `ingestion_requests`, `processing_runs` and `outbox_events` |
| `processing_retention` | Retention | `SELECT`, `DELETE` on `validation_issues`, `rejected_records` and `outbox_events` |
| `processing_reprocess` (V16, decision 0026) | Source reprocess | `SELECT`, `INSERT` on `ingestion_requests`; `SELECT`, `INSERT`, `UPDATE` on `outbox_events`; for the refetch list, `SELECT` on `security_daily_market_summaries` and `SELECT (isin, security_name, industry_basic)` on `securities` |

No role has DDL, `DELETE` outside retention, or any access to Flyway's history table, and there are no default privileges: a migration that adds a table grants it to the roles that need it. `FunctionRolesIT` runs every function's real work logged in as its role and fails if any role holds a privilege missing from this table. The reader role's sessions are also read-only (`default_transaction_read_only`) with a 10-second `statement_timeout`, set on the role by migration V6. The migration function logs in only as the master user. RDS requires a master user; its password is generated, stored and rotated by RDS in Secrets Manager. Only the migration function may read that secret, when invoked, through a Secrets Manager interface endpoint with private DNS; it migrates as the master user, which owns the schema. No NAT gateway is needed for this call or for the private PostgreSQL connection. IAM authentication requires TLS: the connection URL verifies the server against the RDS certificate bundle for the region, which the package carries as `rds/ap-south-1-bundle.pem` and `make package` checks. Terraform (plan PR 46) sets `DATABASE_URL` with `sslmode=verify-full` and `sslrootcert=/var/task/rds/ap-south-1-bundle.pem`, a file path because the driver does not read classpath resources. Tests and local runs log in with a password, because the IAM switch (`DATABASE_IAM_AUTHENTICATION`) is off there.

### 23.6 Deployment

The deployment workflow uploads the build artifact to S3 and applies Terraform. On the first release, API routes, queue consumption, and schedule targets remain absent until migration succeeds. On later releases, they stay active on the old live aliases during migration. The workflow publishes new function versions, invokes the migration function and stops on failure (including an index left invalid by a concurrent build, section 22.1), then moves the live aliases and applies Terraform again to activate any missing triggers.

Screener triggers (decision 0011, G3 review): the screener routes, and the warm-up rule's target and Lambda permission, are created only after the live aliases point at a version that has `ReadApiHandler`. A trigger created in the first apply would invoke the old version still behind the alias: warm-up events would fail in `ApiGatewayHandler`, and screener requests would reach code without the screener. So they are gated by `enable_screener_triggers`, which defaults to `true`. The workflow's first apply sets it to `true` only when the screener routes are already in the application state, the same probe it uses for `enable_live_triggers`; the final apply sets it to `true`. On the deploy that introduces the screener, the routes and the warm-up therefore appear only after promotion. On later deploys they stay as they are. A manual run with `repair_screener_indexes` set invokes the migration function's repair mode (section 22.1) before `migrate`. A failed first migration leaves the triggers absent; the queue retains its messages. Because the previous release keeps serving during a migration, migrations are additive only: none drops, renames, or narrows a table or column the previous release uses ([decision 0001](../decisions/0001-no-nat-and-gated-releases.md)). There is no container image and no health endpoint; CloudWatch alarms cover function errors, dead-letter queue depth, the age of the oldest pending outbox event, API 5xx responses, and the screener's latency, server errors and the database's CPU credits (section 20.10).

### 23.7 Consequences for data-fetch-service

The fetch service consumes this service's API endpoint and route ARN, signs the submission request, and grants its delivery role `execute-api:Invoke`. Its Lambdas call public sources and run outside the shared VPC; they do not require NAT or the network endpoints.

### 23.8 Logs and metrics

Every function writes its logs to standard output as one JSON object per line, in Spring Boot's Logstash format. Lambda sends standard output to CloudWatch Logs. Each line in a job's scope carries `jobId` as a top-level field, and `attemptNumber` once an attempt has started. Admission logs `Submission accepted` or `Submission replayed` with the job's `jobId` once its transaction commits; the worker logs `Attempt ended` with the job's status and the attempt's duration. Logs never quote source values, or exception messages that may contain them (section 19).

Metrics are written to standard output as CloudWatch embedded metric format lines, in the namespace `BondPlatform/DataProcessing`. Recording a metric makes no network call, so it does not slow a job. Dimensions take only a small, fixed set of values; job IDs and source values are never dimensions. A metric with dimensions is also published under the coarser set the table lists, so one alarm covers every dataset. Recording happens after the job's state is committed, and a failure to record is logged and ignored.

| Metric | Unit | Dimensions | Recorded |
|---|---|---|---|
| `JobOutcome` | Count | `Dataset` and `Outcome` (the job's status: `COMPLETED`, `COMPLETED_WITH_ERRORS`, `RETRY_PENDING` or `FAILED`); `Outcome` alone | By the worker when an attempt it saw end ends, including a job of a dataset no handler processes, and when it fails a job whose attempts were used. An attempt cut short by a timeout or an `Error` records nothing; the sweeper later fails that job and counts it in `StuckJobsFailed` |
| `RunDuration` | Milliseconds | `Dataset`; none | By the worker when an attempt ends, from its start to its end |
| `StuckJobsFailed` | Count | none | By the sweeper once a day (section 23.3) |
| `OldestPendingOutboxAge` | Seconds | none | By the sweeper once a day, after its sweep; zero when nothing is pending |
| `ScreenerRequest` | Count | `Route` (`bonds`, `facets`, `bond`, `volumes`, `position`) and `Outcome` (`SUCCESS`, `FORBIDDEN`, `CLIENT_ERROR`, `SERVER_ERROR`); `Route` alone | By the read function when a screener request completes (section 20.10) |
| `ScreenerLatency` | Milliseconds | `Route` and `Refreshed` (`true` when the request attempted to load the screener copy, a failed load included) | By the read function when a screener request completes, from the request's arrival in the application to its completion |
| `ScreenerCopyLoad` | Milliseconds | `Trigger` (`request`, `warmUp`) | By the read function after each successful load of the screener copy (section 20.9) |
| `YieldComputation` (decision 0020) | Count | `Trigger` (`bhavcopy`, `nsdl`, `recompute`, and since decision 0028 `icdm`) and `Outcome` (`AVAILABLE` or the headline yield's reason, `CALCULATION_ERROR` included); `Outcome` alone | By the worker after a bhavcopy, reported-trades or NSDL publication commits, and by the yield recompute function after each batch (section 24.9) |
| `YieldComputationDuration` (decision 0020) | Milliseconds | `Trigger` | With `YieldComputation`, the time spent computing and writing the records |
| `ReadmittedJobs` (decision 0026) | Count | `Dataset` and `Outcome` (`ADMITTED`, `ALREADY_ADMITTED`, `PREVIOUSLY_FAILED`, `SKIPPED`); `Outcome` alone | By the source reprocess function after each ordering group's transaction commits (section 25.6) |
| `YieldPriceBasis` (decision 0028) | Count | `Trigger` (`bhavcopy`, `icdm`, `nsdl`, `recompute`), `Basis` and `Source`; `Change` alone | With `YieldComputation`, and by the worker after a reported-trades publication commits: one count per price-basis decision in force (section 26.8) |

Alarms on these metrics are part of the deployment (plan stack I): `JobOutcome` with `Outcome` = `FAILED`, any `YieldComputation` with `Outcome` = `CALCULATION_ERROR` (decision 0020, section 24.9), any `StuckJobsFailed`, and `OldestPendingOutboxAge` above ten minutes after the daily sweep, or missing for a day. Per screener route (decision 0011): `ScreenerLatency` with `Refreshed=false` p95 above 300 ms in 3 of 5 minutes, and server errors above 1% of `ScreenerRequest` for 5 minutes; and the database's `CPUCreditBalance` below 50 for 15 minutes (section 20.10). None of the alarms notifies anyone while `alert_email` is unset, an accepted risk for the screener pilot.

## 24. Bond yield

Built and deployed (D-0 to D-4b merged on 2026-12-21, the first production recompute ran on 2026-12-22; [plan, completed](../plans/completed/bond-yield.md)). Agreed design (approved at G2 on 2026-12-21; decisions 0020 and 0021; [bond-yield-hld.md](bond-yield-hld.md)). For every BSE daily market summary the service stores one yield record, computed when the summary is published and recomputed when the bond's NSDL inputs change. Since calculation version 2 (decisions 0028 and 0029, section 26) each record is computed on its bond's decided price basis, recorded on the record, and a bond's records are recomputed when that basis changes. The screener reads the records as stored (sections 20.7, 20.9, 20.12); nothing is computed at read time except the display percent.

### 24.1 Components

A new feature package `bondyield` with the usual layers. ArchUnit rules U-ARCH-01 to U-ARCH-04 apply unchanged.

- `bondyield` depends on `publication.application` (it implements three ports declared there, the third, `PriceBasisReviewer`, since decision 0028), on `screener.domain` (`CashFlowScheduler.latestPerEvent`, `PaymentKind`, `StoredCashFlow`, `InterestSchedule`, `InterestFrequency`, `VolumePeriod`, `YieldReason`, `YieldFigure`, and since decision 0028 `PriceBasis` and `PriceBasisSource`) and on `shared`. Section 26.5 lists the types the price basis adds.
- `publication` does not depend on `bondyield`, and `screener` does not depend on `bondyield`: the screener reads `security_yields` with its own SQL into its own records. No feature cycle forms (U-ARCH-02).
- AGENTS.md's repository map gains `bondyield/` in the PR that creates it (D-1a); its workflow list gains `recompute-yields` and its scripts line `recompute_yields.sh` in the PR that adds them (D-3b), not before, because AGENTS.md names only what the checkout holds.

| Package | Type | Contract |
|---|---|---|
| `bondyield.domain` | `SettlementDate` | `of(tradeDate)`: the next weekday after the trade date (Monday to Thursday: the next day; Friday, Saturday and Sunday: the next Monday). No holiday calendar (owner answer 7; tech debt). Pure |
| `bondyield.domain` | `YieldInputs` (record) | One bond's stored inputs: its `SCHEDULE` cash flows as `StoredCashFlow`s (record dates and `firstRecordedAt` included), `allotment_date` and `redemption_date`. Neither `original_face_value` (NSDL's issue price) nor the coupon rate is an input |
| `bondyield.domain` | `YieldPrices` (record) | One summary's key (ISIN, trade date, exchange) and its `close_price`, `face_value`, `traded_volume` and `turnover`, exact as stored |
| `bondyield.domain` | `YieldCashFlows` | `build(inputs, prices, settlement)`: the payments, kept cash flows and accrual dates of sections 24.3 and 24.4, or the reason that none can be built. Pure |
| `bondyield.domain` | `AccruedInterest` | The accrued interest of section 24.4, rounded to paise. Pure |
| `bondyield.domain` | `DecimalMath` | `ln(x)` for `x > 0` and `exp(x)` to 25 significant digits by series with range reduction; `ln 2` computed once per class load. Pure; never `float` or `double` |
| `bondyield.domain` | `YieldSolver` | `solve(PresentValue f, dirtyPrice, guess)`: the bracketed Newton and bisection of section 24.6. Returns a converged rate, a side of the bracket (`OUT_OF_RANGE`) or `NOT_CONVERGED`. Pure |
| `bondyield.domain` | `XirrPresentValue`, `StreetPresentValue`, `StreetPeriods` | The present-value functions and derivatives of section 24.5, with discount factors built incrementally (section 24.6), and the ISMA period counts |
| `bondyield.domain` | `BondYieldCalculator` | `calculate(prices, inputs, decision)`: one `BondYieldRecord` with every figure and reason, on the bond's `PriceBasisDecision` (section 24.4), `VERSION` 2. Every data condition is a reason; an `ArithmeticException` inside one figure's solve gives that figure `NOT_CONVERGED`. Any other exception is a defect; the application layer contains it per bond (section 24.7) |
| `bondyield.domain` | `BondYieldRecord` (record) | The stored record of section 22.1 (`security_yields`, with `price_basis` and `price_basis_source` since V17) without `computed_at`; `failed(prices, settlement)` builds the `CALCULATION_ERROR` record |
| `bondyield.domain` | `YieldRange` | The range rule: a converged value from −0.05 to 0.50 inclusive is shown; any other is `OUT_OF_RANGE` |
| `bondyield.application` | `BondYieldInputs` (port) | `inputsFor(isins)`: every listed bond's `YieldInputs` in two statements; `bseSummaries(isin, fromExclusive)`: that bond's BSE summaries as `YieldPrices`, all when `fromExclusive` is `null`; `isinsWithBseSummaries(afterIsin, limit)` in ascending order; `anchorDate()`: the latest BSE trade date, empty when no BSE summary is stored; a bond with no stored security or cash flow gets `YieldInputs` with no cash flows and no dates; `evidenceFor(isins)`: the price-basis history read of section 26.6 |
| `bondyield.application` | `BondYieldStore` (port) | `upsert(records, computedAt)`: one batch `INSERT … ON CONFLICT (isin, trade_date, exchange_name) DO UPDATE`; `lockSecurity(isin)`: the recompute's row lock; returns whether the security row exists (no exception for a missing one). `limitLockWait(timeout)`: `SET LOCAL lock_timeout` (`set_config(..., true)`) for the caller's transaction; the use case, not the adapter, chooses the 30 seconds (added by D-3a, because the application layer holds no JDBC type) |
| `bondyield.application` | `ContainedCalculation` | Runs `BondYieldCalculator.calculate` for one summary and turns any `RuntimeException` it throws into the `CALCULATION_ERROR` record; it collects the failures of one transaction and logs one `Yield calculation failed` line per bond with their count (section 24.9). Only the pure calculation is inside: no port call, so a database failure is never caught here |
| `bondyield.application` | `RecordBondYields` | Implements `publication.application.SummaryYieldRecorder`: `recordFor(summaries, now)` reviews the price basis of the file's bonds (`ReviewPriceBases`, section 26.6), computes, through `ContainedCalculation`, the record of every BSE summary in the list on its bond's decision and upserts them; returns `YieldCounts`. `@Transactional(propagation = MANDATORY)`: it runs only inside the bhavcopy's publication transaction |
| `bondyield.application` | `RecomputeBondYields` | Implements `publication.application.SecurityYieldRecomputer`: `recomputeFor(isin, now)` reviews that bond's price basis and recomputes its BSE summaries in the window of section 24.7 (`MANDATORY`, inside the NSDL publication). `recomputeAll(isin, now)` (`@Transactional`, `REQUIRED`) reviews the bond's price basis and recomputes every BSE summary of one bond after `SET LOCAL lock_timeout = '30s'` and the row lock through `BondYieldStore.lockSecurity` (`SELECT isin FROM securities_data.securities WHERE isin = ? FOR UPDATE`, its own statement, so its role reads nothing else); its only caller holds no transaction, so each call is its own transaction on the one pooled connection (a `REQUIRES_NEW` would wait for a second connection the pool of 1 never gives) |
| `bondyield.application` | `RecomputeStoredYields` | `run(afterIsin)`: the one-off recompute of section 24.8, one bond at a time through `recomputeAll`, within the time budget; returns `RecomputeProgress(done, nextIsin, isins, summaries, counts)`. Not transactional |
| `bondyield.adapter.persistence` | `JdbcBondYieldInputs`, `JdbcBondYieldStore`, `BondYieldSql` | Bound parameters only; `NUMERIC` read to `BigDecimal` with its stored scale |
| `bondyield.adapter.config` | `BondYieldConfiguration` | Creates the above; creating them reads nothing |
| `publication.application` | `SummaryYieldRecorder`, `SecurityYieldRecomputer` (ports) | Called by `PublishDailyMarketSummaries` and `PublishSecurityDetails` (section 24.7); both return `YieldCounts`. `PriceBasisReviewer` (decision 0028) is called by `PublishReportedTrades` (section 26.1) |
| `publication.domain` | `YieldCounts` (record) | The number of records per headline outcome (`AVAILABLE` or a `YieldReason` name), for the logs and the metric; declared here so `publication` names no `bondyield` type |
| `lambda` | `YieldRecomputeHandler` | The `yield-recompute` function's entry point (section 24.8) |
| `screener.domain` | `YieldReason` (enum) | `NO_PRICE`, `MATURED`, `NO_CASH_FLOWS`, `MISSING_FUTURE_AMOUNTS`, `INCONSISTENT_SCHEDULE`, `IRREGULAR_SCHEDULE`, `NOT_CONVERGED`, `OUT_OF_RANGE`, `CALCULATION_ERROR`, `NOT_YET_COMPUTED`. In `screener.domain` because both the screener's responses and `bondyield` use it and `screener` may not depend on `bondyield` |
| `screener.domain` | `YieldFigure` (record) | `value` (a decimal yield, scale 12, or `null`) and `reason` (`YieldReason`, or `null`); a value only without a reason or with `OUT_OF_RANGE`. In `screener.domain` beside `YieldReason`, because `ScreenerBond` carries one (section 20.11) and `screener` may not depend on `bondyield` (U-ARCH-02); `bondyield`'s records use it |
| `screener.domain` | `InterestSchedule` | Gains `of(distinctInterestDates, asOfDate)`, building the three lists of section 20.9's statement 3 from a full ascending date list, so `bondyield` classifies with the same rule |
| `screener.domain` | `CashFlowScheduler` | Its existing rule "the entries with a due date, the last recorded per event type and due date" becomes the public `latestPerEvent(flows)`; nothing else changes |
| `screener.domain` | `StoredCashFlow` | Gains `recordDate` (nullable), the stored `record_date`. The details route does not send it |

### 24.2 Inputs and settlement

- **Prices.** `close_price` for the XIRR and the street yield; `turnover ÷ traded_volume`, rounded half-even to paise, for the VWAP yield. Prices are per bond, in the unit of `face_value` (section 20.6, "Price convention"). Whether a close includes accrued interest is decided per bond (decision 0028, section 26.4): `CLEAN` (most bonds, and the default), `DIRTY` or `ACCRETED`, and section 24.4 applies that basis to the close and the VWAP price alike. Calculation version 1 took every close as clean (owner answer 3 of the bond-yield requirement, decision 0021); that held for BSE's reported (`icdm`) prices, which the calibration matched within 0.5 bp as clean plus accrued interest, but on the same days about one `fgroup` close in ten sat about one accrued-interest amount above BSE's clean price (section 26). BSE's `face_value` is the outstanding face value after partial redemptions, and the price is per that face value (decision 0021). Only summaries with `exchange_name = 'BSE'` get a record.
- **Cash flows.** NSDL's `SCHEDULE` list only: its amounts are per bond, and NSDL lists interest and redemption as separate entries (in the 60 calibrated bonds, every redemption amount is principal or principal with a premium; no interest is folded into it). The `INTEREST` list's amounts are in another unit (decision 0014) and are not read. Only each payment's total and its `PaymentKind` are used: never `CashFlowScheduler`'s principal and interest split, whose principal follows `original_face_value`, NSDL's issue price, and so would call a redemption premium interest.
- **Other inputs.** `allotment_date` (the first accrual period), `redemption_date` (the full-redemption check), and the summary's `face_value` (the face-value check of section 24.3).
- **Settlement date** `S` = `SettlementDate.of(trade_date)`, the next weekday (owner answer 7). Every day count is from `S`. Calibrated against BSE's `icdm` yields of 1 October 2026: next weekday has every one of 46 bonds within 5 bp of BSE (median 0.29 bp); T+0 is as close (median 0.34 bp, 23 : 21 bonds closer) and the next business day slightly worse, so one day's data cannot tell T+0 from next weekday (decision 0021). A later calibration on more `icdm` days may change the rule with a new calculation version.
- **Dates.** Each cash flow is dated by its `due_date`, never `payment_date`, unadjusted for holidays (SEBI circular SEBI/HO/DDHS/DDHSPOD1/P/CIR/2025/72, now clause 9 of Chapter XXII of the NCS Master Circular; HLD section 3.1).

### 24.3 Cash flows and reasons

`YieldCashFlows.build(inputs, prices, S)`, in these steps; every later step reads only the **resolved payments** of step 2:

1. **Payments.** `CashFlowScheduler.latestPerEvent(flows)`: every `SCHEDULE` entry with a due date, the one recorded last per event type (trimmed, case ignored) and due date, each with its `PaymentKind`, amount (or none), `record_date` and `firstRecordedAt`.
2. **Moved payments are resolved first, over all payments, before settlement is looked at.** A payment NSDL moves by a few days leaves its old entry stored (cash flows are append-only, decision 0014). Payments of one kind are grouped in date order into clusters whose neighbours are due fewer than 15 days apart; a later payment that is not itself a full redemption and is due on the date of the bond's latest `FULL_REDEMPTION` is never joined to a cluster (a short final period, decision 0012; full redemptions are not exempt, so a moved full redemption's stale entry is still resolved). Each cluster of two or more keeps only the payment recorded last (`firstRecordedAt`); if two share the latest recording time, the bond is `INCONSISTENT_SCHEDULE` (step 5). Because this ignores `S` and record dates, a coupon moved across the settlement date or across its record date is compared with its old entry, and the stale entry can never be kept, be the accrual start or be the next coupon.
3. **Coupon dates** are the due dates of resolved `INTEREST` payments whose amount is above 0 or not stored. Nothing else is a coupon date: a redemption, whatever its amount, carries no interest for accrual, and a redemption premium is a cash flow only. A bond with no coupon date, past or future, is a **zero-coupon** bond. A bond is **cumulative** at `S` (decision 0029; calculation version 1 called it "paid at maturity" and required that no coupon date at all, past or future, differ from the final one) when every coupon date after `S`, ex-interest ones included, is the due date of its latest full redemption, there is at least one, and its final interest period is not a regular coupon period: no coupon date precedes the final one; or the latest that does, `P`, precedes it by more than 375 days (longer than any regular period, `InterestFrequency`'s yearly window ending at 375); or the final interest `I` is more than 0.50 a year of the kept redemption total `R` over `(P, final]` (`I × 365 ÷ (R × days) > 0.50`, `YieldRange`'s upper bound: no regular coupon is that large). So a stale past interest entry in NSDL no longer hides a cumulative bond (`INE039A09OG1`, which holds 15 years of interest in its 2027 payment), while a regular bond in its final coupon period still accrues from its last coupon. Coupon dates before `S` are read only for that test; they are never cash flows (step 4).
4. **Kept payments** are the resolved payments due after `S` whose `record_date` is after `S` or not stored. A payment due after `S` with a `record_date` on or before `S` is **ex-interest**: it belongs to the seller and is left out whole (AC-7). A missing record date is read as the buyer's (cum-interest), the more common case.
5. **Reasons**, checked in this order; the first that applies is the reason of every figure that needs cash flows:
   1. `NO_CASH_FLOWS`: the bond has no `SCHEDULE` entry with a due date.
   2. `MATURED`: `redemption_date` is on or before `S`; or resolved payments are due after `S` but every one of them is ex-interest (the seller receives everything left).
   3. `INCONSISTENT_SCHEDULE`, by dates and kinds only:
      - two payments of one cluster share the latest recording time (step 2);
      - no resolved payment is due after `S` while `redemption_date` is after `S` or not stored (a schedule that ends before the bond does);
      - no `FULL_REDEMPTION` among the kept payments (for example `INE939X07275`, whose schedule lists coupons and no redemption);
      - a kept payment due after the last kept full redemption;
      - the last kept full redemption due 15 days or more from a stored `redemption_date` (NSDL's final due date differs from the instrument's redemption date by a day for three of 60 calibrated bonds, all matching BSE; decision 0021). This also refuses a perpetual bond, stored with redemption date 31 Dec 9999, whose schedule redeems at a call date (`INE062A08314`): that would be a yield to call (out of scope);
      - no accrual start (section 24.4: an interest-bearing bond with no coupon date before `N` and no `allotment_date`, or whose `allotment_date` is on or after `N`, so that `N − L` would be 0 or less).
   4. `MISSING_FUTURE_AMOUNTS`: a kept payment has no amount (NSDL listed the date without the amount; never estimated, owner answer 5). It comes before the amount checks below, so a missing amount is always reported as such.
   5. `INCONSISTENT_SCHEDULE`, by amounts (every kept amount is now known):
      - a kept amount below 0;
      - **face value**: the kept redemption total `R` (every kept `PARTIAL_REDEMPTION` and `FULL_REDEMPTION` amount) is below half or above five times the summary's `face_value`, when that is stored and above 0. Both sides are the buyer's outstanding principal: BSE's `FACE VALUE` follows partial redemptions (decision 0021: on 4,782 traded bond-days of 13 Oct–18 Dec 2026, the median of `R` ÷ face value is 1.000, 85% lie within 1%, 97.6% within the band), and the kept redemptions are what is left to repay. This catches principal in another unit than the price: NSDL schedules holding issue totals, and `INE549K07IV3`, whose schedule redeems ₹10,000 against a ₹1,000 face value. A redemption premium passes (`INE0Z4807015` redeems 1.6 times);
      - **several full redemptions** (NSDL labels each instalment of some bonds "Full Redemption"; two such bonds match BSE within 0.5 bp when every instalment is a cash flow, decision 0021): with more than one kept `FULL_REDEMPTION`, any of them but the last at or above the summary's `face_value`, or `R` above 1.25 times it, or no `face_value` stored. A stale full redemption therefore cannot double the principal (a 9% bond at par would otherwise show about 20%), while instalments of about half the face value each pass (`INE03K307215`: 2 × ₹50,000 on ₹1,00,000; `INE1VXE07023`: ₹52,573 and ₹50,863, 1.03 times).
6. Otherwise the cash flows are the kept payments' amounts on their due dates, ascending; payments due on one date add up. Every cash flow is then above or equal to 0.

### 24.4 Accrued interest

- `N`: the first kept coupon date; `I`: the amount of the resolved `INTEREST` payment due on `N`.
- `L`: the latest coupon date before `N` (a past one, or an ex-interest one after `S`); with none, `allotment_date`. Coupon dates are resolved (section 24.3, step 2), so `L` is never a stale moved entry.
- `A = I × (S − L) ÷ (N − L)`, days counted as calendar days, rounded half-even to paise (scale 2). For an ex-interest trade `L` is after `S`, so `A` is negative: the accrual restarts from the payment the seller keeps (AC-7).
- `A = 0` for a zero-coupon bond, for a bond cumulative at `S` (section 24.3, step 3; owner default "Zero-coupon and cumulative bonds accrue nothing"), and when no kept payment is a coupon date. A redemption premium never accrues.
- The issuer's Actual/Actual day count (NCS Master Circular, Chapter III) is already inside NSDL's amounts; `A` takes the actual-day share of the next amount.
- **Price basis** (decision 0028; the bond's decision of section 26.4, stored on the record as `price_basis` and `price_basis_source`):
  - `CLEAN`: clean price `= close_price`, dirty price `D = close_price + A`, VWAP dirty price `vwap_price + A`;
  - `DIRTY` and `ACCRETED`: `D = close_price` and the VWAP dirty price `= vwap_price` (the trades of the day were at the same quoting); clean price `= close_price − A` (for `ACCRETED`, `A` is 0 at any `S` where the bond is cumulative, so clean `=` close). When `close_price − A` would be below 0 (an implausible price against its accrual), the clean price is stored `null` and the figures still solve on `D`.
  - So `dirty_price = clean_price + accrued_interest` holds for every stored record (V15's check), exact (scale at most that of the close price, and 2). The solvers use these stored values, so a record's figures always follow from its stored prices.

### 24.5 The three figures

**XIRR** (headline; Actual/365 Fixed, annual compounding, as Excel `XIRR` defines it; owner answer 1). With `dᵢ` the days from `S` to the `i`-th cash flow's due date:

```text
f(r)  = Σ CFᵢ · q(r)^dᵢ − D,           q(r) = exp(−ln(1 + r) / 365)
f'(r) = −(1 / (365 · (1 + r))) · Σ dᵢ · CFᵢ · q(r)^dᵢ
```

**Street yield** (ISMA: ActualActual ISMA periods, compounded `m` times a year, aligned with QuantLib's `ActualActual(ISMA, schedule)`, section 24.11):

- **Compounding**, in this order: a zero-coupon bond or a bond cumulative at `S` compounds yearly (`m` = 1, by anniversaries, AC-5); otherwise the frequency `F` = `InterestSchedule.of(coupon dates, S).frequency(redemption_date, S)` (section 20.6's rule over the coupon dates of section 24.3) gives `m` = 12, 4, 2 or 1 for `MONTHLY`, `QUARTERLY`, `HALF_YEARLY` or `YEARLY`; `F` = `AT_MATURITY` gives `m` = 1 by anniversaries; `F` = `OTHER` gives no street yield, reason `IRREGULAR_SCHEDULE`. The compounding used is stored as `street_yield_compounding` (`MONTHLY`, `QUARTERLY`, `HALF_YEARLY` or `YEARLY`; `null` when no street yield was attempted).
- **Notional periods.** With `p` = 12 ÷ `m` months, `B(x, d)` counts the ISMA periods from `x` to `d`: `k` whole notional periods counted back from `d` by `p` months while they stay after `x`, plus the share of the notional period containing `x`: `B = k + (Pₖ − x) ÷ (Pₖ − Pₖ₊₁)` with `Pⱼ` = `d` minus `j·p` months (end of month clipped).
- **Periods `tᵢ`.**
  - Coupon bonds: periods are counted along the bond's resolved coupon dates, whether kept or ex-interest, from the period that contains `S`. `P` is the latest coupon date on or before `S` (with none, `allotment_date`) and `Q` the first coupon date after `S`. `t(Q) = (Q − S) ÷ (Q − P)` when `Q − P` days is a regular gap of `F` (`InterestFrequency.forGap`); otherwise (a long or short first period, or an allotment off the cycle) `t(Q) = B(S, Q)`. Each later coupon date adds 1 when its gap from the previous coupon date is a regular gap of `F`, and otherwise `B(previous, date)` (a short or long stub). An ex-interest `Q` is no cash flow, but its period still counts, so the first kept coupon of an ex-interest trade is a little more than one period away. A cash flow on a date that is not a coupon date (a partial redemption off the cycle) has `t` = `t(previous coupon date)` + its share of the coupon period containing it, `(d − previous) ÷ (next − previous)`, or `t(Q) − (Q − d) ÷ (Q − P)` if it falls before `Q`; after the last coupon date, `t(last) + B(last, d)`.
  - Zero-coupon bonds and bonds cumulative at `S`: `t = B(S, d)` for each cash-flow date `d` with `p` = 12 months (whole years back from `d`, plus the share of the year containing `S`).
  - Edges the rules above leave open (`StreetPeriods`, D-1c): (1) with no coupon date after `S`, `t = B(S, d)` for each cash-flow date; (2) with no start `P` (no coupon date on or before `S` and no `allotment_date`), `t(Q) = B(S, Q)` and a cash flow before `Q` gets `t(Q) − B(d, Q)`; (3) when `t(Q) − (Q − d) ÷ (Q − P)` for a cash flow before `Q` would be 0 or negative (a short irregular first period), it falls back to `t(Q) − B(d, Q)`, so periods stay positive and ascending; (4) when a cash flow inside a coupon gap `(a, b)` would get `t(a) + (d − a) ÷ (b − a)` at or past `t(b)` (a short stub: its step `t(b) − t(a)` is below 1, while the share of the gap is up to 1), every cash flow inside that gap gets `t(a) + (d − a) ÷ (b − a) · (t(b) − t(a))` instead, so it stays strictly inside the gap; a gap where none overshoots keeps the rule above, so no figure changes for a schedule in which every coupon date after the settlement date carries a cash flow (where a coupon date has none, the old period could already lie past that date and the new, scaled one replaces it); the rule is keyed on whether any flow overshoots, so a flow just inside the threshold keeps the unscaled share of the gap and the period is not continuous in the date across the threshold, which keeps the stored figures of bonds that already computed (the first production recompute, 2026-12-22, stored one `CALCULATION_ERROR` from such a schedule). The compounding is the `StreetCompounding` enum of `bondyield.domain`, which D-1d reuses for the stored `street_yield_compounding`.
- `g(y) = Σ CFᵢ · (1 + y/m)^(−tᵢ) − D`.

**VWAP yield**: the XIRR with `D_vwap = vwap_price + A`. `NO_PRICE` when `traded_volume` is `null` or 0, or `turnover` is `null`.

`NO_PRICE` for the XIRR and street yield when `close_price` is `null` or 0. A price reason is checked first, so a bond without a price and without cash flows has `NO_PRICE`.

### 24.6 Solver and cost

`YieldSolver.solve` for a present value that falls as the rate rises (every cash flow is 0 or more, section 24.3):

1. `D ≤ 0`: `NOT_CONVERGED`. Bracket `[−0.99, 10]` (−99% to +1,000%, owner answer 9). Because `f` falls strictly, it has one root at most: `f(10) > 0` means the root is above 1,000% and `f(−0.99) < 0` that it is below −99%; both are `OUT_OF_RANGE` without a value (an extreme price, never a failure to converge).
2. **Start** at the cash-weighted guess `r₀ = ((ΣCFᵢ − D) ÷ D) ÷ T`, with `T` = `Σ(CFᵢ·dᵢ) ÷ ΣCFᵢ ÷ 365` the cash-weighted life in years (for the street yield, `m·((1 + r₀)^(1/m) − 1)`), clamped into `[−0.5, 1]`. Each iteration evaluates `f` and `f'` in one pass; it narrows the bracket by the sign of `f`; it takes the Newton step when that lies strictly inside the bracket, and the midpoint otherwise or when `|f|` did not fall by half since the last iteration.
3. Converged when the bracket is narrower than `1E-14`, or when both `|f| ≤ 1E-12 × D` and the Newton step `|f / f'| ≤ 1E-12`: the price test alone leaves a yield error of about `1E-12 × (1 + r) ÷ duration`, which for a payment a day away exceeds the 1e-10 of AC-4's round trip, so the step test makes the yield, not the price, accurate. At most 200 iterations; reaching the cap is `NOT_CONVERGED`.
4. The result is rounded `HALF_EVEN` to 12 decimal places, the stored precision, well inside AC-4's 1e-6.
5. **Precision.** Present values are summed at 20 significant digits (`MathContext(20, HALF_EVEN)`), `ln` and `exp` at 25. Twenty digits leave eight beyond the stored 12 decimal places of a yield below 10. An `ArithmeticException` ends that figure as `NOT_CONVERGED`.
6. **Incremental discount factors.** Cash-flow dates are ascending. XIRR: `v₁ = q^d₁`, then `vᵢ = vᵢ₋₁ · q^(dᵢ − dᵢ₋₁)`, each `q^gap` computed once per evaluation for each distinct gap (a monthly bond has at most four), with `f'`'s sum in the same pass. Street yield: `u = (1 + y/m)^(−1)`; a regular period multiplies by `u`, a fraction costs one `exp(−frac · ln(1 + y/m))`. So an evaluation costs one `ln`, one `exp` and one multiplication per cash flow plus a few per distinct gap.
7. `YieldRange` then gives `OUT_OF_RANGE` for a converged value below −0.05 or above 0.50; the value is stored and never sent (section 20.12).

**Cost budget.** Per summary, the three figures take at most 2 ms of CPU at the worker's share of a vCPU (1,024 MB; Lambda gives one vCPU's worth at 1,769 MB): about 3 × 8 evaluations of `n + 60` multiplications at 20 digits for `n` cash flows. That is under 1 second for a 450-bond file and under 0.5 seconds for one bond's 250 summaries, half the requirement's original 2 and 1 seconds. That estimate is not what the test gates: I-YLD-07 gates 3 and 1.5 seconds on the median of three warm passes (a cold first pass is run first and printed), because the worker is mostly warm and the extra cost of a cold first invocation is the JVM's JIT compilation of this code, not the calculation. Its cold first pass is printed for information and a cold-start figure is not gated. I-YLD-07 measures it (section 24.11); the owner's gate R-GATE checks `YieldComputationDuration` from any real run in production (HLD section 8). The warm figures I-YLD-07 measured, scaled to the worker's share, exceed that estimate (GitHub's runner 1,639 ms for the 450 bonds and 828 ms for the 250 summaries; the development machine up to 1,718 ms and 973 ms), so the estimate does not hold. **Budget raised (owner, 2026-12-21).** The requirement's target was 2 s for the 450-bond bhavcopy and 1 s for one bond's 250 summaries. On slower GitHub runners all three warm passes were consistently 1,966 to 2,005 ms and 1,041 to 1,044 ms (PR #142), so the code cannot meet 2 s and 1 s on every runner; the owner approved raising the gated budgets to 3 s and 1.5 s as a requirement change. The test's warnings at the 1 s and 0.5 s design estimate stay, so the gap stays visible, and no calculation changed.

### 24.7 Writes, ordering and idempotency

**Bhavcopy** (section 8.1). `PublishDailyMarketSummaries.publish` calls `SummaryYieldRecorder.recordFor(accepted, now)` after `summaries.upsertAll` and before `completion.complete`, in the same transaction. The recorder reads the inputs of the file's ISINs in two statements (`security_cash_flows` with `isin = ANY(?)` on the unique index leading with `isin`, and `securities` by key), reviews the price basis of those bonds (section 26.6: one history read, one key read and one batch upsert of the decisions), computes one record per accepted BSE summary from the summary's own prices on its bond's decision, and upserts them in one batch. `publish` returns the created ISINs and the counts (`PublishedSummaries`), and the pipeline records the metric after commit.

**NSDL** (section 13.7). `PublishSecurityDetails.publish`, after the appends, calls `SecurityYieldRecomputer.recomputeFor(isin, now)` when the request changed a yield input: it appended at least one cash flow (either category), or changed `allotmentDate`, `redemptionDate`, `originalFaceValue` or `couponRate` (the last two are not inputs, but AC-2 names them and the recompute is cheap). The window is the bond's BSE summaries with `trade_date` in `(anchor − 12 months, anchor]`, the screener's universe window (`VolumePeriod.TWELVE_MONTHS.windowStartExclusive(anchor)`, anchor the latest BSE trade date). Summaries older than the window keep their record until the next manual recompute (tech debt). The anchor (the latest BSE trade date) is read without a lock, so a bhavcopy that commits just after the read can move the window by a day: the recompute then covers a window up to one day stale, and any summary it missed is rewritten by the next change to the bond or the next manual recompute (section 24.8). A `FAILED` request publishes nothing and recomputes nothing.

**Failures** (owner, 2026-12-20: "isolate per bond, alarm"). A defect in the calculation never fails a publication: `ContainedCalculation` turns any `RuntimeException` from `BondYieldCalculator.calculate` into that summary's `CALCULATION_ERROR` record, logs one `Yield calculation failed` line per bond per transaction with the count of its failed summaries (every figure `null` with that reason, the settlement date and prices kept, the rest `null`), counts it under `Outcome` `CALCULATION_ERROR`, and the publication goes on. The alarm of section 24.9 reports it. A failure of a port (reading inputs, the upsert) is a database failure and still fails the transaction and the job, as any publication failure (sections 8.3 and 13.7): summaries, cash flows and yields roll back together. An `Error` is never caught.

**Ordering and locking.**

- Every yield and price-basis write happens while its transaction holds the security row's `FOR UPDATE` lock, taken before any input is read: the bhavcopy locks every traded ISIN in ISIN order (`SecurityRepository.lock`), the reported-trades publication every tracked ISIN of its file in ISIN order (section 26.1), the NSDL publish its one ISIN (`lockValues`), and the recompute its one ISIN (`lockSecurity`).
- A bhavcopy job (`trade-date:` group) and an NSDL job (`isin:` group) may run at once for one ISIN. The second to reach the row waits for the first to commit. Spring's default isolation is PostgreSQL's `READ COMMITTED`, so the second transaction's reads, all issued after the lock, see the first one's summaries or cash flows. Whichever commits last has computed from both. No other order can leave a record computed from inputs older than the latest committed ones.
- Two bhavcopy jobs of different trade dates lock the same rows in the same ISIN order and serialise; each writes only its own trade date.
- No lock cycle: bhavcopies and reported-trades jobs lock in ISIN order, the others one ISIN each. The two jobs of one trade date share the ordering group `trade-date:{date}` and never run at once (section 26.6 gives their order).

**Idempotency.** A record depends only on its summary's row, the bond's stored inputs, its price-basis decision (itself a function of stored inputs, section 26.6) and the calculation version. Reprocessing a file writes identical figures. An older file processed late writes its own trade date and reviews its bonds' price basis with that day added to the evidence (section 26.6): when the basis stays, no other day changes (AC-3); when it changes (`BASIS_CHANGED`), every stored BSE summary of the bond is recomputed on the new basis, as any basis change does. `computed_at` is the transaction's time and is the only field that changes on a rewrite.

**Calculation version.** `BondYieldCalculator.VERSION` (2 since decision 0029: the price basis and the cumulative rule; 1 before). A change to any rule of sections 24.2 to 24.6 or any threshold of section 26.4 increments it with a decision record, and the owner reruns section 24.8.

### 24.8 One-off and repeat recompute

- **Function.** `yield-recompute` (section 23.1): handler `YieldRecomputeHandler`, timeout 15 minutes, 1,024 MB like every function, reserved concurrency 1 (two runs never overlap), database role `processing_yield_recompute` (section 23.5), no trigger, no API route, no Lambda permission for any service: it runs only when invoked directly.
- **Event.** A JSON object whose only member is `recomputeYields`, an object whose only member `afterIsin` is `null` or 12 letters and digits. Anything else fails the invocation with "Invalid recompute event", naming no value.
- **Run.** `RecomputeStoredYields.run(afterIsin)` reads the ISINs with a BSE summary in ascending order after `afterIsin`, 500 at a time, each read in its own short read-only statement, and for each calls `RecomputeBondYields.recomputeAll(isin, now)`: one transaction that sets a local `lock_timeout` of 30 seconds, locks the row `FOR UPDATE`, reads the inputs and every BSE summary of that ISIN (all dates), reviews its price basis (section 26.6), computes through `ContainedCalculation` on that decision and upserts. It stops starting new ISINs once 12 minutes have passed by the injected clock.
- **Answer.** `{"done": true|false, "nextIsin": "<last ISIN committed>"|null, "isins": n, "summaries": n, "outcomes": {"AVAILABLE": n, …}}`.
- **Lock timeout.** A row lock not granted in 30 seconds (SQL state `55P03`, `lock_not_available`) rolls that ISIN's transaction back; the run ends the batch there and answers `done: false` with `nextIsin` the last committed ISIN, logging `Yield recompute lock timeout` (WARN). The script invokes again from it, so the waiting publication finishes first.
- **Other failures.** A calculation defect is contained per summary (section 24.7) and the run goes on. Any other exception (a database failure) logs `Yield recompute failed` (WARN, with the last committed `nextIsin`) and fails the invocation; the ISINs committed before it stay.
- **Interruption.** Each ISIN commits alone, so a timeout or failure loses at most the ISIN in progress. Running again from `null` rewrites identical values; running from `nextIsin` resumes.
- **How the owner runs it.** GitHub Actions → "Recompute yields" (`.github/workflows/recompute-yields.yml`, `workflow_dispatch` only, `main` only, environment `prod`, OIDC with `AWS_ROLE_TO_ASSUME`) → Run workflow, with the optional input `after_isin`. The workflow reads the function name from the application root's `function_names` output and runs `scripts/recompute_yields.sh`, which invokes the `live` alias synchronously (`AWS_MAX_ATTEMPTS=1`, read timeout above the 15-minute function timeout, never retried by the CLI), passes `nextIsin` back until `done`, and prints each batch's counts. A failed invocation stops the script with the last `nextIsin`, to rerun with `after_isin`. Agents never run it.
- **When.** Once after the release of D-3b (R-RUN, HLD section 8), and after any calculation-version change: for version 2, once after task D-2b of the yield-price-basis plan is deployed and its validation recorded (R-RECOMPUTE), after which no record keeps version 1.
- **IAM.** The function's role holds its logs, its network interfaces and `rds-db:connect` as `processing_yield_recompute` only (`infra/application/functions.tf`); no SQS or S3 grant. Nothing in this repository can invoke it but the workflow's deployment role (the account's other principals are managed outside this repository), and no Lambda resource policy names any service. The function is deployed and its alias promoted by every release like the others, but nothing calls it until the owner runs the workflow.

**Runbook: recompute yields.**

The workflow shares the deploy concurrency group so that a deploy cannot move the `live` alias during a run. A group keeps one running and one pending run, and a newer pending run cancels the older one, so dispatch a recompute only when no deploy is pending, and afterwards check that the head of `main` was deployed (a cancelled pending deploy is released by the next merge or a manual deploy). Before the first run, confirm that the deployment role's `lambda:InvokeFunction` covers the new function's `live` alias (the role is defined outside this repository). The measured warm figures quoted for the load test are from GitHub runner runs and vary by about 40% between runs; the gate is the median of three warm passes within one run.

- **Run.** Actions, "Recompute yields", Run workflow on `main`, `after_isin` empty. The log prints one line per batch: `done`, `isins`, `summaries`, `nextIsin` and the outcome counts. The run ends with "Recompute finished."
- **Interrupted** (a failed or cancelled run, a database failure, a stopped batch). The script's error names the last `nextIsin`; run the workflow again with it as `after_isin`. Starting from the beginning is also safe: it rewrites identical values.
- **A batch that is not done and recomputed no bond.** A bond's row lock was held past 30 seconds, so the script stops and never spins on it. The answer names no ISIN: open the `yield-recompute` function's log group and find the WARN `Yield recompute lock timeout`; its `isin` is the bond that could not be locked and `nextIsin` the last committed one. Wait for the publication holding that bond (a worker job, in the worker's log) to finish, then run again with `after_isin` set to that `nextIsin`. The ISIN is deliberately not added to the answer: the log already carries it, and the handler would need an extra database read to name it.
- **A failed invocation.** The log group shows `Yield recompute failed` (WARN, last committed `nextIsin`, `exceptionClass`). The ISINs committed before it stay. Fix the cause (the database, a deploy in progress), then resume from `nextIsin`.
- **Afterwards.** `YieldComputation{Trigger=recompute}` counts every outcome; an `OUT_OF_RANGE`, `NO_PRICE` or other reason is a data condition, while `CALCULATION_ERROR` raises the `yield-calculation-errors` alarm (section 24.9).

### 24.9 Observability

Logs, in the job's logging context (`jobId`, `attemptNumber`) where there is one:

| Event | Level | Fields |
|---|---|---|
| `Yields recorded` | INFO | `summaries`, one count per outcome (`available`, `outOfRange`, `noPrice`, `matured`, `noCashFlows`, `missingFutureAmounts`, `inconsistentSchedule`, `notConverged`, `calculationError`), `durationMs` |
| `Yields recomputed` | INFO | `isin`, `summaries`, the outcome counts, `durationMs`; only when the NSDL publish recomputed |
| `Yield calculation failed` | WARN | Once per bond per transaction: `isin`, `summaries` (how many of that bond's summaries failed in this transaction), `firstTradeDate`, `exceptionClass` and the top stack frame's class and method of the first failure; never the message, a price, an amount or a yield |
| `Yield recompute batch` | INFO | `isins`, `summaries`, the outcome counts, `nextIsin`, `done`, `durationMs` |
| `Yield recompute lock timeout` | WARN | `isin` (not recomputed), `nextIsin` (last committed) |
| `Yield recompute failed` | WARN | `nextIsin` (last committed), `exceptionClass` |

No log line holds a price, amount, turnover, accrued interest or yield. ISINs are identifiers and are logged (owner, 2026-12-20). Section 26.8 adds the price-basis counts to these lines, the reported-trades job's `Reported trades published` and `Price basis changed`.

Metrics (section 23.8), recorded after the transaction commits; a failure to record is logged and ignored:

| Metric | Unit | Dimensions |
|---|---|---|
| `YieldComputation` | Count | `Trigger` (`bhavcopy`, `nsdl`, `recompute`, `icdm`) and `Outcome` (`AVAILABLE` or the headline XIRR's reason, `CALCULATION_ERROR` included); `Outcome` alone |
| `YieldComputationDuration` | Milliseconds | `Trigger` |
| `YieldPriceBasis` | Count | `Trigger`, `Basis` and `Source`; `Change` alone (section 26.8) |

**Alarm** (owner, 2026-12-20, superseding the requirement's "no alarms"): `yield-calculation-errors`, the sum of `YieldComputation` with `Outcome` = `CALCULATION_ERROR` above 0 in 5 minutes, missing data not breaching, to the existing alarm topic, like `failed_jobs` (`infra/application/alarms.tf`). Its `alarm_description` reads "A bond yield could not be calculated; the publication itself succeeded. See LLD section 24.9, runbook." The topic notifies someone only once `alert_email` is set, a production input still `pending` (implementation context, "Alert recipient"; tech debt of 2026-10-11). Setting it is the owner's reminder R-ALERT, which blocks no task (owner, 2026-12-21): the value takes effect at the next deploy, and the SNS email subscription must then be confirmed from the email it sends. Until then this alarm, like every other, is visible only in the CloudWatch console.

**Runbook: `yield-calculation-errors`.**

- **Meaning.** The pure calculation of section 24.5 threw for at least one bond and summary in the last 5 minutes. `ContainedCalculation` caught it: the bond's publication (the bhavcopy's summaries, or NSDL's cash flows) committed as usual, and the record was stored with `CALCULATION_ERROR` and no figures, which the site shows as "Not available". Nothing is retried, and no job is `FAILED` because of it.
- **Where to look.** The log group of the function that ran the calculation, chosen by the metric's `Trigger`: the worker's for `bhavcopy` and `nsdl`, the `yield-recompute` function's for `recompute`. There, the WARN `Yield calculation failed` lines in the alarm's window, one per bond per transaction, with `isin`, `summaries`, `firstTradeDate`, `exceptionClass` and the top stack frame. `YieldComputation{Trigger, Outcome=CALCULATION_ERROR}` shows which path (bhavcopy, NSDL, recompute) and how many. Reproduce offline from the bond's public details response and its NSDL schedule; the log holds no price, amount or yield.
- **Recovery.** A fix PR to section 24.5's code with a test reproducing the bond. If the fix changes any rule of sections 24.2 to 24.6, it increments `BondYieldCalculator.VERSION` with a decision record. After its deploy, the owner reruns Actions, "Recompute yields" (section 24.8), which rewrites the stored `CALCULATION_ERROR` records. Until then the affected bonds show "Not available"; no data is lost. Every other reason is a data condition seen on the metric, without an alarm. A database failure fails the job and is caught by `JobOutcome{Outcome=FAILED}`'s existing alarm.

### 24.10 Configuration

| Setting | Default | Production |
|---|---|---|
| Settlement rule, range −5% to 50%, search −99% to +1,000%, 15-day duplicate gap, face-value band 0.5 to 5, 200 iterations, tolerances, 20 and 25 digits | constants in `bondyield.domain` | requirement values (owner answers 7 and 9) and this section |
| Recompute batch 500 ISINs, time budget 12 minutes, `lock_timeout` 30 seconds | constants in `RecomputeStoredYields` and `RecomputeBondYields` | design values |
| `yield-recompute` timeout 900 s, reserved concurrency 1, 1,024 MB (Terraform, `infra/application`) | as stated | design values |
| Price-basis thresholds and the cumulative rule's limits | constants in `PriceBasisDecider` and `AccrualTimeline` | section 26.9 |

### 24.11 Tests

`docs/engineering/testing-strategy.md`, "Bond yield": U-YLD-01 to U-YLD-16 and I-YLD-01 to I-YLD-08, and I-ADM-07d (the price basis adds U-YLD-17 to U-YLD-26 and I-YLD-09 to I-YLD-13, section 26.10); the screener's U-SCR-29 to U-SCR-31 and I-SCR-19; extended U-SCR-07, U-SCR-14, U-SCR-18, I-SCR-15a, I-SCR-16, I-READ-06, I-DB-01 and I-OPS-05.

**Oracles** (owner, 2026-12-20: Excel is not required; established libraries are). `src/test/resources/fixtures/yield/` holds the fixtures (cash flows with record dates, prices, face value, settlement), `generate_golden.py` with its pinned `requirements.txt` (QuantLib-Python and `pyxirr`, versions pinned by D-1), the generated `golden.json` (the `ln`, `exp`, `street` and `xirr` sections), `real-bonds.json` (the bonds of `calibration/`, with their reasons and oracles, D-1d) and a `README.md` recording the tool versions and the command. The script runs offline, by hand; CI only reads its output. For each fixture:

- **XIRR, oracle 1:** QuantLib `CashFlows.yieldRate(leg, D, Actual365Fixed(), Compounded, Annual, includeSettlementDateFlows = False, settlementDate = S, npvDate = S, accuracy 1e-12, maxIterations 10000, guess 0.05)`, with `leg` one `SimpleCashFlow(amount, dueDate)` per cash flow.
- **XIRR, oracle 2:** `pyxirr.xirr(dates, amounts)` (Actual/365 Fixed, annual), with `−D` on `S` first and then the cash flows.
- **Street yield:** QuantLib `CashFlows.yieldRate` on the same leg with `ActualActual(ActualActual.ISMA, schedule)`, `Compounded` and the frequency `m`, the same settlement and npv dates. For coupon bonds `schedule` is the date-vector `Schedule([P, every resolved coupon date after P…], NullCalendar(), Unadjusted, Unadjusted, Period(m), DateGeneration.Backward, False, isRegular)`, with `P` the period start of section 24.5 (the latest coupon date on or before `S`, or `allotment_date`), so the schedule always contains `S`, also for an ex-interest trade whose first kept coupon is a period later; `isRegular` is true for each period whose gap is a regular gap of `F`. For zero-coupon bonds and bonds cumulative at `S` it is `Schedule(start, final due date, Period(Annual), NullCalendar(), Unadjusted, Unadjusted, DateGeneration.Backward, False)`, `start` the anniversary before `S`.
- **Where the LLD and QuantLib differ.** Two cases are not expected to agree: a zero-coupon bond's cash flow off the final date's anniversaries (QuantLib measures it within the backward annual schedule; section 24.5 by its own anniversaries), and coupon dates NSDL drifts by a day or two off the `p`-month cycle inside a long first or a stub period. Such fixtures carry a hand value instead, computed in the script by Python `decimal` at 40 digits from section 24.5's formulas, and the README lists each with both values. Long first coupon, short final stub, zero-coupon anniversaries and a partial redemption off the coupon cycle each have a hand-valued fixture as well as the QuantLib value.
- **`ln` and `exp` references** for U-YLD-01 are Python `decimal` at 40 digits, generated by the same script.

Real bonds are snapshots of the public read API for bonds traded in the 13 Oct–18 Dec 2026 bhavcopies; U-YLD-06 adds fixtures built from the NSDL schedules of `INE918K07QV3` (a zero-coupon bond whose NSDL redemption omits a premium, so its yield is wrong inside the range), `INE03K307215` (instalments labelled "Full Redemption"), `INE549K07IV3` (face-value mismatch), `INE939X07275` (no redemption), `INE062A08314` (perpetual redeemed at a call date), `INE01HV07593` (final due date a day before the redemption date, computes) and an amortised bond whose bhavcopy face value has stepped down (`INE148I07NG9`, ₹400 on a ₹1,000 issue), to keep that behaviour explicit. `calibration/` holds the offline evidence of decision 0021 (`calibrate_icdm.py` with its extracted inputs and per-bond results, `face_value_check.py`, and a README with both outputs); no test reads it. I-YLD-07 carries the `load` tag; the PR that adds it extends `load.yml`'s path filter, `make test-load` and AGENTS.md's description of them to `bondyield/**`.

## 25. Reprocessing stored source files

Agreed (2026-12-20, decision 0026; approved at G2 on 2026-12-22). Section 24 is the bond yield of decision 0020, merged and deployed.

### 25.1 Purpose and limits

A contract version change (decisions 0022 and 0023) reaches existing data only when its files are processed again. The reprocess command admits the stored jobs of one dataset again under the current contract versions, so the worker reads their manifests and files again and stores what the new contracts select. It reads nothing itself and calls no source. It works only while the fetch service still holds the files: its artifact bucket expires run artifacts and manifests 30 days after they are written (data-fetch-service LLD section 7, "S3 object layout and lifecycle"). The bucket held 865 runs on 2026-12-20: 819 NSDL runs for 808 ISINs (11 ISINs have two runs) and the 46 bhavcopies of 13 Oct to 18 Dec 2026. Only the latest completed job of each ordering group is readmitted (section 25.2), so about 808 NSDL jobs and 46 BSE jobs. For the files written on 2026-12-20, expiry is about 2027-01-19. A job whose files have expired fails with `SOURCE_NOT_FOUND` (section 21) and changes no data.

### 25.2 Selection

`ReadmitStoredJobs` (`admission.application`) walks the ordering groups of one dataset (the input `BSE` selects `urn:bond-platform:dataset:bse-debt-trades` and its `trade-date:{date}` groups, `NSDL` selects `urn:bond-platform:dataset:nsdl-security` and its `isin:{isin}` groups) in ascending byte order (`COLLATE "C"`, so the cursor does not depend on the database's collation), after the `afterGroup` cursor. The groups are read 100 at a time by a statement that no index supports: it scans and sorts `ingestion_requests` (a few thousand rows) for each page, about 9 pages for an NSDL run, an accepted cost recorded in the tech-debt list. For each group, inside one `READ COMMITTED` transaction that first takes the group's admission lock (`lockOrderingGroup`, the advisory lock of `AdmitSubmission`):

1. Its candidate is its latest job of the selected dataset (`dataset_urn`) by `acceptance_sequence` whose status is `COMPLETED` or `COMPLETED_WITH_ERRORS`. No candidate: `SKIPPED`.
2. `SKIPPED` when the candidate already pins the current source contract version, so a group processed under the new contracts, by a live job or an earlier reprocess, is left alone.
3. `SKIPPED` when the candidate's `submitted_at` is more than 29 days before the invocation's clock: its files may be gone, and a day is kept in hand for the bucket's asynchronous expiry.
4. `SKIPPED` when any job of the group and of the selected dataset accepted after the candidate has a status other than `FAILED`. Such a job is newer data, queued or done; reprocessing the older manifest after it would overwrite newer scalars (section 13.5 orders requests by submission). A newer `FAILED` job wrote nothing, so it does not block.
5. Otherwise the candidate is readmitted (section 25.3): `ADMITTED`; or, when a job with the reprocess idempotency key already exists (a rerun with the same label), `PREVIOUSLY_FAILED` if that job is `FAILED` and `ALREADY_ADMITTED` otherwise, and nothing is admitted. A job of the label that has not failed is accepted after the candidate, so step 4 skips its group first; `ALREADY_ADMITTED` therefore arises only when step 5 itself finds the identity, a race the group's admission lock makes practically unreachable.

**Other datasets in a group** (amended by decision 0027, 2026-12-22). A `trade-date:` group also holds the reported-trades jobs of `urn:bond-platform:dataset:bse-icdm-trades` (section 26.1). Steps 1 and 4 read only jobs of the selected dataset, so a reported-trades job is never a candidate and never blocks a bhavcopy: it writes other tables, and reprocessing an older bhavcopy after it is safe (the bhavcopy's publication reviews the price basis from everything stored, section 26.6). Reported-trades jobs are not reprocessed: `dataset` takes only `BSE` and `NSDL`, and a later contract change of that dataset would add its own value. Catch-up delivery (below) sends any pending event of a group in `ordering_key` order whatever its dataset, as before.

**Reruns with the same label.** A rerun never retries anything under that label. A group whose reprocess job completed is `SKIPPED` by step 2 (that job is now the candidate and pins the current version); one whose reprocess job is still queued, processing or waiting to retry is `SKIPPED` by step 4; one whose reprocess job failed reaches step 5 again, because a `FAILED` job does not block, and is reported `PREVIOUSLY_FAILED`, counted apart so the owner sees it. Such groups are retried with a new label: its key is new, and the failed job does not block step 4. A job that failed with `SOURCE_NOT_FOUND` fails the same way again and changes no data; the runbook sends those ISINs to the refetch instead (section 25.5).

### 25.3 Admission of a reprocess job

The new `ingestion_requests` row copies the candidate's `dataset_urn`, `subject`, `ordering_group`, `event_source`, `run_id`, `inputs`, manifest bucket, key and version, and `dataset_fingerprint`, and sets:

| Column | Value |
|---|---|
| `idempotency_key` | `reprocess:{label}:{originalJobId}` |
| `event_id` | `urn:bond-platform:reprocess:{label}:{originalJobId}` |
| `submission_event` | the candidate's stored event with `id` replaced by that `event_id`; every other attribute, `time` and `data` included, unchanged |
| `payload_hash` | the hash of that event's canonical form, as for a submission |
| pinned contracts | the current versions and hashes (`ContractRegistry.contractsFor`) |
| `submitted_at`, `acceptance_sequence` | now and the next value, so the job runs after every job already in its group |

`label` is the owner's input: 1–40 characters of `[a-z0-9-]`, such as `bond-page-data-1`. The keys are unique (`UNIQUE (idempotency_key)`, `UNIQUE (event_source, event_id)`), so a rerun with the same label finds the job it admitted and admits nothing; a new label admits again. `ManifestVerifier` compares `dataschema`, `subject`, `data.event_type`, `data.event_id`, `data.run_id`, `data.inputs` and `data.dataset_fingerprint` with the manifest (section 19), all copied unchanged, and never the event's own `id` or `time`, so a reprocess job passes it exactly as its original did. The same transaction appends the job's `FILE_PROCESSING` outbox event; after it commits, the invocation sends it as `POST /v1/event-ingestions` does (section 23.4).

**Failures** (each covered by U-ADM-07 and I-ADM-08):

| Failure | Effect | What the invocation does |
|---|---|---|
| The send after a group's commit fails | The job and its pending outbox event stand (section 23.4). Every later job admitted to that ordering group (a live submission, such as a missing-detail request the BSE reprocess caused, a forced NSDL run of the refetch or a bhavcopy for that date) also waits: its own send is skipped because an older event of its group is pending | Counts it in `unsent`, starts no further group and returns `stopReason` `SEND_FAILED` with `nextGroup` the group just committed. The next invocation with the same label delivers the group's pending events first (catch-up delivery, below), the live ones behind it included. If none runs before the next 22:00 IST sweep, the sweep, which fails stuck jobs before it delivers events (section 23.3), fails the reprocess job and every job queued behind it for more than an hour, without a run, then delivers their events, which the worker drops because the jobs are terminal. None of their data lands, and nothing resubmits them (runbook step 6) |
| The group's admission lock is not granted within the 5-second `lock_timeout` (a live submission holds it) | The group's transaction rolls back; nothing of it is stored | Returns `stopReason` `LOCK_TIMEOUT` with `nextGroup` the last group committed, so the next invocation starts at the timed-out group |
| Any other temporary database failure (`TransientDataAccessException`, a lost connection) | The group's transaction rolls back. A connection lost during the commit may still have committed it; then its event is pending and unsent | Returns `stopReason` `DATABASE_ERROR` with `nextGroup` the last group known committed. On resume the committed job is `QUEUED`, so the group is `SKIPPED` by step 4, and the catch-up delivery at the start of the invocation, which finds the pending event by its job's `reprocess:{label}:` key, sends it |
| A programming error | The group's transaction rolls back | Fails the invocation; the workflow stops and prints the last `nextGroup` it received |

Because each group commits alone, a resumed run from `nextGroup`, or a rerun from the start with the same label, admits every remaining group once.

**Catch-up delivery.** Every `reprocessSources` invocation first delivers what earlier invocations with its label left unsent, before it reads any candidate. It finds the ordering groups holding a `PENDING` `FILE_PROCESSING` outbox event whose job (`payload->>'jobId'`) has an idempotency key starting with `reprocess:{label}:`. For each such group, in ascending order, it delivers that group's `PENDING` `FILE_PROCESSING` events in `ordering_key` order, due or not: its own event and the events of any live jobs admitted behind it, so none of them is left for the sweep. It stops a group at its first failed send, and stops altogether after 500 sends or 60 seconds, like one sweep (section 23.4). It uses the existing dispatcher and the function's `sqs:SendMessage` on the processing queue; `SECURITY_DETAILS` events, which go to the fetch service's queue, are never sent by it. Delivered events are counted in `delivered`. When an event is still pending after catch-up, the invocation admits nothing and says why: `SEND_FAILED` when a send failed (the queue is refusing sends), or `CATCH_UP_LIMIT` when no send failed but the 500-send or 60-second cap was reached first (more than about 500 events behind one label, possible only after a long queue outage with live jobs queued behind). The next invocation continues the catch-up.

A reprocess job is an ordinary job from then on: it is queued in its group's FIFO message group, read, processed by both stages and published by the worker with its existing permissions; its status is public at `GET /v1/processing-jobs/{jobId}`. Re-applying an NSDL set writes no unchanged scalar and no existing collection entry (sections 13.5, 13.6); a bhavcopy rewrites its summaries with the same values plus the short name, its coupon rates by the precedence of section 15.3, and its missing-detail requests within their limits (section 14.4). After `bond-yield`, both recompute the same yields.

### 25.4 Refetch list

The ISINs without stored files cannot be reprocessed; the owner fetches them again from NSDL through the fetch service's manual run with `force: true` (`POST /v1/events/nsdl-bond-data/runs` at `https://fetch.kagent.app`, signed with SigV4; data-fetch-service LLD section 14, "REST API"), at a slow pace because NSDL serves a bot-protection page to bursts (fetch-service decision 0005). This service changes nothing for those runs: they arrive as ordinary submissions, pinned to v5. `listRefetch` gives the list: the ISINs, in ascending order after `afterIsin` and at most 1,000 per invocation, that have a BSE summary in the screener window `(anchor − 12 months, anchor]` (section 20.6) and either no NSDL job with status `COMPLETED` or `COMPLETED_WITH_ERRORS` pinned to the current NSDL source contract version, or neither a bond name nor a finest industry level stored (`security_name` and `industry_basic` both null). The second case lists bonds whose isin-details file was empty or an error body when it was fetched (seven of the 808 profiled sets had an isin-details file with every value null; two of them also had NSDL's `No Record Found` error body as their instrument and redemption files), so a completed v5 job brought them nothing to show. They stay on every later list for as long as NSDL keeps sending an empty isin-details file for them, as it did for all seven on 2026-12-20; a refetch that brings the same empty file changes nothing, and the owner may leave them out of later runs. One read-only statement, under a 10-second statement timeout.

### 25.5 Entry point, workflow and runbook

`SourceReprocessHandler` (`lambda`) is the handler of the `source-reprocess` function (section 23.1). It takes exactly one of:

- `{"reprocessSources": {"dataset": "BSE" | "NSDL", "label": "...", "afterGroup": null | "..."}}` → `{"done": true|false, "nextGroup": null | "...", "stopReason": null | "TIME_BUDGET" | "CATCH_UP_LIMIT" | "LOCK_TIMEOUT" | "DATABASE_ERROR" | "SEND_FAILED", "admitted": n, "alreadyAdmitted": n, "previouslyFailed": n, "skipped": n, "unsent": n, "delivered": n}`. It stops starting groups once 4 minutes of its 5-minute timeout have passed (`TIME_BUDGET`) or on a failure of section 25.3, and returns the last group it committed as `nextGroup`; `stopReason` is `null` exactly when `done` is `true`.
- `{"listRefetch": {"afterIsin": null | "..."}}` → `{"done": true|false, "nextIsin": null | "...", "isins": [...]}`.

Any other payload, an unknown member, or a value outside these shapes fails the invocation with a message that names the member and never a value. Reserved concurrency 1, so two runs never overlap; no trigger, so only an invocation by the owner's workflow runs it.

`.github/workflows/reprocess-sources.yml` (`workflow_dispatch` only, inputs `mode` (`reprocess` or `list-refetch`), `dataset`, `label` and an optional `after_group` to resume; runs only on `refs/heads/main`, in the `prod` environment, assuming `AWS_ROLE_TO_ASSUME` through OIDC like `deploy.yml`) runs `scripts/reprocess_sources.sh`. The script invokes the function's live alias synchronously with `AWS_MAX_ATTEMPTS=1` and `--cli-read-timeout 360`, so the CLI never retries an invocation by itself and waits longer than the function's 300-second timeout, and repeats with the returned cursor until `done`, printing each response's counts. On `TIME_BUDGET` or `CATCH_UP_LIMIT` it continues at once; on `LOCK_TIMEOUT` or `DATABASE_ERROR` it waits 30 seconds and continues, and fails after three such responses in a row without a committed group; on `SEND_FAILED` or a failed invocation it fails, printing the last `nextGroup` and the instruction of the runbook. In `list-refetch` mode it writes the ISINs to the workflow artifact `refetch-isins` (kept 7 days). The deploy role already may invoke the service's functions (implementation context, "OIDC deployment role"). Agents never run the workflow or the refetch.

Runbook (owner):

1. Deploy each contract bump while no job of its dataset is queued (AGENTS.md, "PR workflow"); check with `GET /v1/processing-jobs/{jobId}` of the latest jobs, or the queue's depth in the console.
2. Read `securitiesCountWithoutDetails` from `GET /v1/metrics` before the BSE run. Reprocessing the bhavcopies runs decision 0008's missing-detail rule again, so up to that many details requests (still at most three per security, a day apart, section 14.4) go to the fetch service within the run; it fetches them at its own NSDL pace, at most two NSDL requests in flight (data-fetch-service decision 0005, written after such a burst on 2026-12-20).
3. Run "Reprocess sources" with `dataset` `BSE`, then `NSDL`, and one label, on a day before 2027-01-18. Avoid 20:00–22:00 IST: the day's bhavcopy arrives then, and the 22:00 IST sweep fails any job that has waited an hour without progress (section 23.3).
4. Watch `JobOutcome`, the `JobOutcome` `FAILED` alarm and `database-cpu-credits`. A job `FAILED` with `SOURCE_NOT_FOUND` has expired files; its group is listed by step 5.
5. Run it in `list-refetch` mode and submit the listed ISINs as forced NSDL runs at the fetch service, slowly. The ISINs whose isin-details file NSDL sent empty stay on every list while NSDL keeps sending it empty (section 25.4); after one refetch that brings nothing, leave them out of later runs.
6. If the workflow stopped (`SEND_FAILED`, a failed invocation, or three temporary failures in a row), rerun it with the same label and `after_group` set to the printed `nextGroup`, or from the start: nothing is admitted twice, and its catch-up delivery first sends every pending event of the label's groups, the live jobs queued behind them included. After `SEND_FAILED`, rerun as soon as the queue accepts sends, and in any case before the next 22:00 IST sweep. If a sweep ran first, it failed the label's unsent jobs and the live jobs queued behind them: find them in that night's sweeper log lines `Stuck job failed, jobId=…` (with the `StuckJobsFailed` metric) and check each with `GET /v1/processing-jobs/{jobId}`. Retry a reprocess job with a new label (step 7). Resubmit a live job through the fetch service: a forced rerun of its run (`POST /v1/runs/{run_id}/reruns`, data-fetch-service LLD section 14), found in the fetch service's run history for its event and date; a missing-detail NSDL request is also asked again by decision 0008 within its limits.
7. A rerun with the same label retries nothing: completed and still-queued reprocess jobs are `SKIPPED` and failed ones are counted as `previouslyFailed`. To retry failed jobs, run again with a new label after the 22:00 IST sweep has ended any job still waiting; groups already processed under the current contracts are skipped, and jobs that failed with `SOURCE_NOT_FOUND` are left to step 5.

### 25.6 Observability

- Per group, after its transaction commits: INFO `Stored job readmitted` with `jobId` (the new or existing reprocess job), `originalJobId`, `dataset` and `outcome` (`ADMITTED`, `ALREADY_ADMITTED` or `PREVIOUSLY_FAILED`); a `SKIPPED` group logs nothing. A failed send logs WARN `Reprocess event not sent` with `jobId`. Each invocation ends with INFO `Reprocess batch` with `mode`, `dataset`, the six counts, `done`, `stopReason` and `durationMs`. No line holds a label, an ISIN outside `jobId`'s job, or a source value.
- Metric `ReadmittedJobs` (Count, `Dataset` and `Outcome`; section 23.8). The readmitted jobs then record `JobOutcome` and `RunDuration` like every job.
- No alarm is added: the run is manual and watched by the owner through the workflow's output; failures of the jobs it admits raise the existing `JobOutcome` `FAILED` alarm.

### 25.7 Security

- The function's IAM role has `sqs:SendMessage` on the processing queue, `rds-db:connect` as `processing_reprocess`, and its logs and network interfaces, nothing else: no S3 permission, because it reads no file.
- `processing_reprocess` is created by V16 in the pattern of V5 (a login role with `rds_iam`) with the privileges of section 23.5.
- No permission of data-fetch-service changes: its bucket policy only refuses requests without TLS, and the worker's existing grant `ReadFetchedFiles` reads the manifests and files, as it does for every job.
- The invocation payload is validated as above; the label is limited to `[a-z0-9-]` so it cannot alter the event identity's form.

### 25.8 Tests

U-ADM-05 to U-ADM-09, I-ADM-07e, I-ADM-08, I-DB-08 and I-OPS-07 (`docs/engineering/testing-strategy.md`).

## 26. Price basis and BSE reported trades

Agreed design of the `yield-price-basis` feature (decisions [0027](../decisions/0027-bse-reported-trades-dataset.md), [0028](../decisions/0028-bond-price-basis.md) and [0029](../decisions/0029-yield-calculation-version-2.md); cross-repository design in [yield-price-basis-hld.md](yield-price-basis-hld.md); requirement approved at G1 on 2026-12-22, [requirement.md](../plans/active/yield-price-basis/requirement.md)). Section 25 is `bond-page-data`'s (decision 0026); this section follows it and amends its selection (section 25.2, "Other datasets in a group").

The BSE `fgroup` close price is not always clean. On 21 September and 1 October 2026 the same-day comparison of `fgroup` closes with BSE's own clean prices (the `icdm` member of the same archive, 89 ISINs in both files each day) gives a median gap of about −0.5 per ₹100 of face value, and about one bond in ten, mostly public-issue retail NCDs, about one accrued-interest amount above the clean price (for example `INE532F07GZ4`, `INE733E07JI1`, `INE787H07420`). Section 24 adds accrued interest to every close, so for those bonds interest is counted twice. This section adds BSE's reported trades as a dataset (26.1 to 26.3), decides for each bond how its close is quoted (26.4 to 26.6) and applies that basis to every yield it stores (section 24.4).

### 26.1 The reported-trades dataset

- **Source.** The `icdm{DDMMYYYY}.csv` member of the daily `DEBTBHAVCOPY{DDMMYYYY}.zip` that the fetch service already downloads: BSE's reported over-the-counter corporate bond trades, one row per ISIN, about 420 to 440 ISINs a day, of which about 89 are also in `fgroup`. Columns, as BSE writes them: `Security Code`, `Issuer Name`, `Coupon (%)`, `Maturity Date` (`DD/MM/YYYY`), `LTP`, `Weighted Average Price`, `Weighted Average Yield`, `Turnover (Rs. Lakh)`, `ISIN No.`, `Face Value`. The file ends with blank lines and the one-cell record `NOTE:-"Trading price indicates price in per 100 basis"` (section 5.1, footer rule `bseNote`). Prices are per ₹100 of face value and clean (the calibration of decision 0021 matched BSE's yield from the clean price plus accrued interest within 0.5 bp); the yield is in percent.
- **Delivery.** The fetch service's new event `daily-icdm` (fetch LLD section 5, fetch decision 0006) extracts that member from the same archive as a second, independent event, stored as `{exchangeName}_icdm{DDMMYYYY}.csv` and submitted with `dataschema` `urn:bond-platform:dataset:bse-icdm-trades`, `data.event_type` `daily-icdm`, the BSE inputs `{exchangeName: "BSE", tradeDate}` and the subject `exchange/BSE/trade-date/{tradeDate}`, exactly as the bhavcopy (section 2.1). Its filename passes the existing basename rule (`BSE_icdm01102026.csv`: exchange before the first underscore, date before `.csv`). The submission OpenAPI becomes 1.1.0 (26.3).
- **Admission.** `InputRules` gains `BSE_ICDM_TRADES` (`urn:bond-platform:dataset:bse-icdm-trades`, event type `daily-icdm`) with the bhavcopy's input and subject rules. The job's ordering group is `trade-date:{tradeDate}` (`OrderingGroup.forTradeDate`), the bhavcopy's, so the `fgroup` and `icdm` jobs of one trade date run one at a time in acceptance order, including retries (section 23.3). Their order is not fixed: the fetch service schedules `daily-icdm` five minutes after `daily-bhavcopy`, but a retry or a manual run can reverse them; 26.6 gives the same final state in either order. The reprocess command of section 25 selects jobs by dataset, so these jobs never block or replace a bhavcopy's reprocess (section 25.2).
- **Stage 1.** The CSV rules of sections 3 to 5 apply unchanged, plus the contract's footer rule: all-or-nothing per file, header checks, duplicate selection by ISIN (the last valid row wins, section 5.4), the 10 MB limit. Contract `bse-icdm-csv-v1` (26.3).
- **Stage 2 and publication** (`PublishReportedTrades`, one transaction): lock the file's ISINs that have a `securities` row, in ISIN order (`SELECT isin FROM securities_data.securities WHERE isin = ANY(?) ORDER BY isin FOR UPDATE`); upsert one `security_reported_trade_summaries` row per accepted row of a locked ISIN, on `(isin, trade_date, exchange_name)`, nulls overwriting (as section 7); review the price basis of those ISINs (`PriceBasisReviewer.reviewFor`, 26.6); record the job's completion; commit. A row whose ISIN has no `securities` row is accepted and kept in the canonical file in S3 but not published: the dataset never creates a security and never asks NSDL for details (most of its ISINs never trade on the exchange; creating them would start hundreds of NSDL requests a day, fetch decision 0005). Its count is logged (`untracked`, 26.8). The job is `COMPLETED` when the file is valid, whatever that count.
- **A bond new on the same day.** A bond first traded on day `d` gets its `securities` row from that day's bhavcopy. When the `icdm` job of `d` runs first, the bond is untracked and its reported price of `d` is not stored; the bond's later days vote as usual. This is the one case in which the order of the two jobs changes what is stored (26.6, I-YLD-11 excludes it explicitly); a forced rerun of that `icdm` job after the bhavcopy stores the row.
- **Counts.** The job's `counts` are the CSV counts of section 20.3 (`sourceRecords`, `acceptedRows`, `invalidRows`, `supersededRows`; footer records excluded); `JobCounts` gains the URN with these names (task D-1b). `untracked` and `footerRecords` are logged, not counted, so the read schema does not change.
- **Failure.** A malformed file fails its own job with no business-data change, as any CSV; the bhavcopy of that date is unaffected. A database failure (the upsert, the review, the decision write) fails the transaction: reported trades and decisions roll back together and the job retries (sections 8.3 and 23.3). A missing member fails the fetch run and nothing is submitted. Either way the bonds of that day are decided without that day's reported prices (26.4, steps 3 and 4): the bhavcopy never waits for or depends on a reported-trades job.

### 26.2 Data (migration V17)

V17 follows `bond-page-data`'s V16 and is additive: two new tables, two nullable columns on `security_yields`, grants. A plain transactional script; the column `CHECK`s scan `security_yields` once (one row per BSE summary, about 450 a trade day) under its `ACCESS EXCLUSIVE` lock, and the new foreign keys take a lock on `securities`, while the previous release keeps running. The script's first statement, `SET LOCAL lock_timeout = '10s'` (added by D-1a; V16 has none), makes a lock it cannot get in time fail the whole transaction with nothing applied, so the deployment is rerun once the database is quiet, instead of the `ALTER TABLE` queueing every other statement on `security_yields` behind it (I-DB-09). Like V16 it therefore merges only under the owner-confirmed condition of the plan (task D-1a): no job queued or processing, not between 20:00 IST and that day's bhavcopy processing, and no `recompute-yields` or `reprocess-sources` run.

```sql
SET LOCAL lock_timeout = '10s';

CREATE TABLE securities_data.security_reported_trade_summaries (
  isin                    TEXT NOT NULL REFERENCES securities_data.securities(isin) ON DELETE RESTRICT,
  trade_date              DATE NOT NULL,
  exchange_name           TEXT NOT NULL,
  security_code           TEXT,
  coupon_rate_value       NUMERIC CHECK (coupon_rate_value >= 0),          -- percent, as BSE writes it
  maturity_date           DATE,
  last_traded_price       NUMERIC CHECK (last_traded_price >= 0),          -- per 100 of face value
  weighted_average_price  NUMERIC CHECK (weighted_average_price >= 0),     -- per 100 of face value, clean
  weighted_average_yield  NUMERIC,                                         -- percent
  turnover_lakh           NUMERIC CHECK (turnover_lakh >= 0),              -- rupees lakh
  face_value              NUMERIC CHECK (face_value >= 0),
  source_request_id       UUID NOT NULL,
  source_file             TEXT NOT NULL,
  source_location         TEXT NOT NULL,
  created_at              TIMESTAMPTZ NOT NULL,
  updated_at              TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (isin, trade_date, exchange_name)
);

CREATE TABLE securities_data.security_price_bases (
  isin                   TEXT PRIMARY KEY REFERENCES securities_data.securities(isin) ON DELETE RESTRICT,
  price_basis            TEXT NOT NULL CHECK (price_basis IN ('CLEAN', 'DIRTY', 'ACCRETED')),
  price_basis_source     TEXT NOT NULL CHECK (price_basis_source IN ('SOURCE', 'INFERRED', 'DEFAULT')),
  evidence_through       DATE NOT NULL,      -- the bond's latest BSE trade date the decision read
  source_clean_days      INTEGER NOT NULL CHECK (source_clean_days >= 0),
  source_dirty_days      INTEGER NOT NULL CHECK (source_dirty_days >= 0),
  inferred_points        INTEGER NOT NULL CHECK (inferred_points >= 0),
  inferred_slope         NUMERIC CHECK (scale(inferred_slope) <= 4),
  inferred_slope_error   NUMERIC CHECK (inferred_slope_error >= 0 AND scale(inferred_slope_error) <= 4),
  calculation_version    INTEGER NOT NULL CHECK (calculation_version >= 2),
  decided_at             TIMESTAMPTZ NOT NULL
);

ALTER TABLE securities_data.security_yields
  ADD COLUMN price_basis TEXT CHECK (price_basis IN ('CLEAN', 'DIRTY', 'ACCRETED')),
  ADD COLUMN price_basis_source TEXT CHECK (price_basis_source IN ('SOURCE', 'INFERRED', 'DEFAULT')),
  ADD CONSTRAINT security_yields_price_basis_pair
    CHECK ((price_basis IS NULL) = (price_basis_source IS NULL));

GRANT SELECT, INSERT, UPDATE ON securities_data.security_reported_trade_summaries,
  securities_data.security_price_bases TO processing_worker;
GRANT SELECT ON securities_data.security_reported_trade_summaries TO processing_yield_recompute;
GRANT SELECT, INSERT, UPDATE ON securities_data.security_price_bases TO processing_yield_recompute;
```

- `security_reported_trade_summaries` mirrors `security_daily_market_summaries` (section 22.1): composite key, foreign key to the security, the three origin-reference columns, `created_at` and `updated_at`. Its key serves both reads of 26.6; no other index. About 100 to 200 rows a trade day (the tracked ISINs only), kept like every business table (section 21.1).
- `security_price_bases` holds one decision per bond with the evidence it was made from, for the logs and for review; nothing outside section 24 and this section reads it. `calculation_version` is the `BondYieldCalculator.VERSION` that decided it (section 24.7, 26.4 "Thresholds").
- `security_yields.price_basis` and `price_basis_source` are `NULL` on a version 1 record and set on every version 2 record. The pair check involves only these two columns, never `calculation_version`, so the previous release's version 1 upsert, which names neither column, still succeeds on a row that version 2 wrote (a rollback of data-processing-service, HLD section 8; I-DB-09). That row then keeps a stale basis beside version 1 figures: the read API of 26.7 sends `null` for the basis of a version 1 record, and the next recompute rewrites the row.
- `processing_reader` gains nothing: the read API reads the basis from `security_yields` (section 20.12, 23.5).

### 26.3 Contracts

**`bse-icdm-csv-v1`** (stage 1; `contracts/bse-icdm-csv-v1.yaml`, added by task D-1b1 together with `scripts/check_contracts.rb`'s expected list, because `make check-contracts` requires exactly the listed files):

```yaml
id: bse-icdm-csv
version: v1
dataset: urn:bond-platform:dataset:bse-icdm-trades
format: csv

file:
  maxBytes: 10485760
  footer: bseNote            # section 5.1: trailing one-cell NOTE:- records are skipped and counted

fields:
  security_code:          { header: Security Code,          type: text,    requiredValue: false, normalize: [trim, blankToNull] }
  coupon_rate:            { header: Coupon (%),             type: percent, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative], onInvalid: ignoreValue }
  maturity_date:          { header: Maturity Date,          type: date,    requiredValue: false, normalize: [trim, blankToNull, slashDateToDash], onInvalid: ignoreValue }
  last_traded_price:      { header: LTP,                    type: decimal, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative] }
  weighted_average_price: { header: Weighted Average Price, type: decimal, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative] }
  weighted_average_yield: { header: Weighted Average Yield, type: percent, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative], onInvalid: ignoreValue }
  turnover_lakh:          { header: Turnover (Rs. Lakh),    type: decimal, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative] }
  isin:                   { header: ISIN No.,               type: text,    requiredValue: true,  normalize: [trim, blankToNull, uppercase] }
  face_value:             { header: Face Value,             type: decimal, requiredValue: false, normalize: [trim, blankToNull, normalizeGroupedNumber], validate: [nonNegative] }

rowRules: []

duplicates:
  key: isin
```

- `Issuer Name` is not selected: it is free text the service has from NSDL, and an unselected column is ignored (section 2.2).
- `file.footer` is a new contract key (the contract model's `file` block gains an optional `footer` naming a rule of the fixed set; `bseNote` is the only one). It is a code change of D-1b in `CsvFileReader` (the footer test needs the records after the last data record, so the reader holds back one-cell `NOTE:-` records until the next data record or the end of the file). The bhavcopy contract does not name it and reads exactly as before.
- `slashDateToDash` is a new text normalizer in `RuleRegistry` (section 5.2): text of the shape `DD/MM/YYYY` becomes `DD-MM-YYYY`, any other text is unchanged, so the existing `DateParser` (which reads `DD-MM-YYYY` and `YYYY-MM-DD`) parses it. Adding it to the fixed rule set is a code change of D-1b; no other contract uses it, and the date parser itself does not change, so no NSDL date is read differently.
- A bad coupon, date or yield drops only that value (`onInvalid: ignoreValue`, as the bhavcopy's coupon); a negative or malformed price, turnover or face value quarantines the row (section 4.3).

**`bse-icdm-mapping-v1`** (stage 2):

```yaml
id: bse-icdm-mapping
version: v1
sourceContract: bse-icdm-csv-v1

target: securities_data.security_reported_trade_summaries
fields:
  security_code: securityCode
  coupon_rate: couponRate                    # { value, unit: PERCENT }, stored as coupon_rate_value
  maturity_date: maturityDate
  last_traded_price: lastTradedPrice
  weighted_average_price: weightedAveragePrice
  weighted_average_yield: weightedAverageYield
  turnover_lakh: turnoverLakh
  face_value: faceValue
  isin: isin
```

Fixed in code and specified here, as for the bhavcopy: only accepted rows are mapped; trade date and exchange come from the manifest; rows are upserted on `(isin, tradeDate, exchangeName)` with nulls overwriting; an unknown ISIN creates nothing (26.1). The mapping has no `securityFields`: the reported coupon never changes a security's coupon rate (decision 0004's precedence is unchanged).

**Submission OpenAPI 1.1.0** (`data-processing-service-openapi.yaml` and its JSON twin, written by D-1b; additive): `SubmissionData.event_type` enum gains `daily-icdm`; `SubmissionEvent.dataschema` enum gains `urn:bond-platform:dataset:bse-icdm-trades`; the single `if bse-debt-trades / else nsdl` pair becomes three `if`/`then` pairs in `allOf` (each URN with its event type and subject pattern; `daily-icdm` takes `BseInputs` and the subject pattern `^exchange/BSE/trade-date/[0-9]{4}-[0-9]{2}-[0-9]{2}$`). A submission valid under 1.0.0 stays valid. The fetch service re-syncs its copy with its own documentation sync target in its task F-1.

**Test fixture.** `src/test/resources/fixtures/bse/BSE_icdm01102026.csv`: the real header, real rows of the 1 October 2026 file (public market data, trimmed to the rows the tests need) and the file's real tail byte for byte (the CRLF blank lines and the `NOTE:-` record), so U-CSV-15 and I-CSV-11 prove the footer rule on BSE's own bytes. The bhavcopy fixture's real header is `bond-page-data`'s task D-2 (`bse-debt-bhavcopy-csv-v3`), which this feature does not touch.

**Delivered by D-1b1 (corrections to the text above).** (1) The contract model's CSV types were `text`, `decimal`, `integer` and `percent`; `maturity_date` needs `date`, so a CSV field may now be `date`: after its normalizers the text goes through `DateParser` (the same one as JSON fields) and the canonical value is ISO `YYYY-MM-DD`; an invalid date is `INVALID_DATE`, and with `onInvalid: ignoreValue` drops only that value. A date field takes no number rules. (2) `weighted_average_yield` also lists `validate: [nonNegative]`, because every number field of a CSV contract must (startup check); a negative yield therefore drops the value, like a bad one. (3) `InternalModel` gains the target `securities_data.security_reported_trade_summaries` (fields `isin`, `securityCode`, `couponRate`, `maturityDate`, `lastTradedPrice`, `weightedAveragePrice`, `weightedAverageYield`, `turnoverLakh`, `faceValue`), and a mapping of a `bse-icdm-trades` source must target it while every other CSV mapping still must target the daily summaries. (4) `slashDateToDash` changes only text that is entirely `DD/MM/YYYY` (two, two and four digits). (5) `CsvFileReader.Outcome.Completed` and `CsvCanonicalizer.Outcome.Completed` carry `footerRecords` (0 without a footer rule); the record numbers of the `MALFORMED_CSV` detail count footer records as records. (6) The pair `bse-icdm-csv-v1`/`bse-icdm-mapping-v1` is not yet in `data-processing.contracts` of `application.yaml`: D-1b2 adds it with `InputRules.BSE_ICDM_TRADES` and the handler, so until then no deployment loads, admits or processes the dataset; `make check-contracts` and the unit tests load the files from the classpath. D-1b2 has added it.

### 26.4 Deciding a bond's price basis

`PriceBasisDecider.decide(inputs, days)` (`bondyield.domain`, pure) returns one `PriceBasisDecision`: a basis (`CLEAN`: the close excludes accrued interest; `DIRTY`: it includes it; `ACCRETED`: a cumulative bond, whose close holds the interest built up since issue), a source (`SOURCE`: BSE's reported clean prices; `INFERRED`: the bond's schedule or price path; `DEFAULT`: no evidence) and its evidence. Only these pairs occur: `CLEAN` with any source, `DIRTY` with `SOURCE` or `INFERRED`, `ACCRETED` with `INFERRED`. `inputs` is the bond's `YieldInputs` (section 24.1); `days` are the bond's BSE summaries in its **evidence window**, `trade_date` in `(L − 12 months, L]` with `L` the bond's own latest BSE trade date (`VolumePeriod.TWELVE_MONTHS.windowStartExclusive(L)`), each with its close, face value, traded volume, number of trades and that day's reported weighted average price, if any. The window is anchored on the bond's own latest trade, not the global anchor, so a decision changes only when that bond's own stored inputs change (a summary, a reported trade or its schedule); the global anchor moving on does not change it.

Notation, per day `d` with settlement `S = SettlementDate.of(d)`: `c` the close per ₹100 of face value (`close_price ÷ face_value × 100`), `w` the reported weighted average price (already per ₹100), `A` the accrued interest of section 24.4 at `S` for one bond and `a = A ÷ face_value × 100`. A day **builds** when `YieldCashFlows.build` at its `S` gives cash flows (not `NO_CASH_FLOWS`, `MATURED`, `INCONSISTENT_SCHEDULE` or `MISSING_FUTURE_AMOUNTS`) and `A` is defined there. `A` comes from `AccrualTimeline` (26.5): the coupon dates of section 24.3 step 3 resolved once per bond, then `N`, `L` and `A` per settlement exactly as section 24.4 (U-YLD-18 proves it equal to the calculator's `A`). Only building days vote or enter the fit; a day that does not build (for example a trade after the final record date, `MATURED`) neither votes nor fits nor decides anything. Arithmetic is `BigDecimal` at `MathContext(20, HALF_EVEN)`; nothing is rounded before a comparison.

Steps, in order; the first that decides ends the decision:

1. **No question to answer → `CLEAN`, `DEFAULT`.** The bond has no coupon date (zero-coupon: `A` is always 0, so the basis changes nothing); or no BSE summary; or no day of its window builds (no figure needs a basis). A bond whose latest days do not build keeps the decision its building days give, so a bond traded after its final record date is not switched to `CLEAN` and recomputed (U-YLD-22).
2. **Cumulative → `ACCRETED`, `INFERRED`.** The bond is cumulative at the settlement of its latest building day (section 24.3, step 3: the cumulative rule). The source is `INFERRED` because NSDL's schedule, not a price, decides it.
3. **Reported prices → `SOURCE`.** Each building day with `c`, `w` above 0, a face value above 0 and `a ≥ 1.0` (at least ₹1 accrued per ₹100; below it a day's market move of about 0.5 per ₹100 would swamp the gap) gives `r = (c − w) ÷ a` and votes **clean** when `|r| ≤ 0.35`, **dirty** when `|r − 1| ≤ 0.35`, and nothing otherwise. With `C` clean and `D` dirty votes, the larger decides when `C + D ≥ 2` and it is at least twice the smaller (two votes against none decide; one vote alone, a tie or a near tie does not). Single-trade days vote too: the band is their filter, because an odd trade lands in neither band and casts no vote. On 1 October 2026, 44 of the 84 bonds with `a` above 0.25 had `|r| ≤ 0.25`, and the known dirty bonds had `r` from 0.74 to 0.97 (approximate accrued interest; the validation of 26.10 reports the distribution with exact accrued interest from NSDL schedules).
4. **Price path → `INFERRED`.** From the building days that are not **noisy** (a noisy day has at most one trade and at most one bond traded, `number_of_trades ≤ 1` and `traded_volume ≤ 1`, or a `null` in either; one retail lot is often far off the market) and have `c` above 0:
   1. at least 8 points, falling in at least two accrual periods (different `N`) with at least 2 points each, so the window holds a coupon **boundary**: the step at an ex-date is what separates accrued interest from a market move. Otherwise no inference;
   2. fit `c = α + γ·t + β·a` by least squares, `t` the days from the first point divided by 365 (the trend term absorbs a steady market move), and the standard error `σβ` of `β` from the residual variance with `n − 3` degrees of freedom. A singular fit (or an `ArithmeticException`) means no inference;
   3. **dirty** when `β − 2σβ ≥ 0.7` and `β + 2σβ ≤ 1.3`; **clean** when `β − 2σβ ≥ −0.3` and `β + 2σβ ≤ 0.3`; otherwise nothing: the whole two-standard-error interval must lie inside one band;
   4. **agreement**: no inference when any vote of step 3 in the window is for the other basis, so inference never overrides a reported price.
   The decision stores `inferred_points`, `β` and `σβ`, each rounded half-even to 4 decimal places.
5. **Otherwise → `CLEAN`, `DEFAULT`** (owner answer: clean by default).

The rule reads only stored inputs and is deterministic: the same summaries, reported trades and schedule give the same decision and the same evidence.

**What the rule decides today without reported prices.** Steps 1, 2 and 4 were checked on the 46 stored trading days of 13 October to 18 December 2026 for the 808 bonds with an NSDL schedule and a BSE history (stored `fgroup` files only, no reported prices; scripts kept outside the repository, run with `python3 -I`), counting only the days the rule admits: step 2 decides 149 bonds `ACCRETED`/`INFERRED` (cumulative at their latest building day by the version 1 test of the scripts; the cumulative rule of decision 0029 can only add bonds), and they never reach step 4; step 4 decides 2 (`INE020B07GX4` `DIRTY`, β 1.01, σβ 0.05, 12 points; `INE549K07EQ2` `CLEAN`, β 0.07, σβ 0.11, 8 points); 657 stay `CLEAN`/`DEFAULT`: 528 with fewer than 8 points, 50 with 8 or more but no boundary, 78 whose interval leaves the bands, 1 singular. Replayed day by day, no bond's step 4 decision changes except those two, once each, from `DEFAULT`. The rule of the first design (one fit of `c` on `a`, a no-boundary branch) decided 15 by step 4 and changed 21 decisions, 8 bonds two or more times (`INE229U07186`, `INE964R07192`). So inference is a narrow fallback; reported prices are the main evidence. Its accuracy against reported prices is not measured yet: the validation of 26.10 measures it before the thresholds are frozen.

**Thresholds** are constants of `PriceBasisDecider` (26.9). Until task D-2b stores the first decision they may change without a new calculation version (no stored record depends on them; D-2a writes `CLEAN`/`DEFAULT`). The validation of 26.10 is therefore read, and the owner's R-VALIDATE met, **before D-2b merges**: if it misses, the thresholds change, step 4 is removed, or the feature stops, all before D-2b. Step 4 is kept only if the holdout of 26.10 shows no disagreement with a `SOURCE` decision. With the backfilled reported prices of every stored day (plan, R-ICDM-BACKFILL before D-3) the holdout covers every bond with a `SOURCE` decision; only if it still yields fewer than about 5 step 4 decisions does the owner decide whether to keep or remove the step. From D-2b's merge on, a change to any threshold is a calculation change: a new `BondYieldCalculator.VERSION`, a decision record and a recompute (section 24.7).

### 26.5 Components

`bondyield` keeps its layering and its dependencies (section 24.1); `publication` gains one port and names no `bondyield` type; `screener` gains two enums. ArchUnit U-ARCH-01 to U-ARCH-04 apply unchanged.

| Package | Type | Contract |
|---|---|---|
| `screener.domain` | `PriceBasis`, `PriceBasisSource` (enums) | `CLEAN`, `DIRTY`, `ACCRETED`; `SOURCE`, `INFERRED`, `DEFAULT`. In `screener.domain` beside `YieldReason`, because both the read API and `bondyield` use them and `screener` may not depend on `bondyield` |
| `bondyield.domain` | `BasisEvidenceDay` (record) | One BSE summary of the window: trade date, close, face value, traded volume, number of trades, and the reported weighted average price or `null` |
| `bondyield.domain` | `AccrualTimeline` | `of(inputs)`: the resolved payments and coupon dates of section 24.3 steps 1 to 3, built once; `buildsAt(S, faceValue)`: whether the day builds (26.4; the face value because the amount checks of 24.3 read it, delivered by D-2a1); `accruedAt(S)`: section 24.4's `A` (or none when no kept coupon date exists); `cumulativeAt(S)`: the cumulative rule; `periodOf(S)`: the `N` of `S`. Pure |
| `bondyield.domain` | `PriceBasisDecision` (record) | Basis, source, `evidenceThrough`, `sourceCleanDays`, `sourceDirtyDays`, `inferredPoints`, `inferredSlope` and `inferredSlopeError` (nullable); `basisEquals(other)`, `sourceEquals(other)` and `evidenceEquals(other)` |
| `bondyield.domain` | `PriceBasisDecider` | `decide(inputs, days)`: section 26.4. Pure; never throws for valid inputs (a singular fit or an `ArithmeticException` in it means no inference) |
| `bondyield.domain` | `BondYieldCalculator` | `calculate(prices, inputs, decision)`: section 24's record on the decision's basis (section 24.4), with `price_basis` and `price_basis_source` set; `VERSION` 2 |
| `bondyield.application` | `BondYieldInputs` (port) | Gains `evidenceFor(isins)`: the one bounded history read of 26.6, every listed bond's window as `BasisEvidenceDay`s in one statement |
| `bondyield.application` | `BondPriceBases` (port) | `decisionsFor(isins)` (one statement by key); `upsert(decisions, now)` (one batch on `isin`); `relabel(isin, decision, now)`: `UPDATE security_yields SET price_basis_source = ?, computed_at = ? WHERE isin = ? AND exchange_name = 'BSE' AND price_basis = ? AND price_basis_source <> ?` |
| `bondyield.application` | `ReviewPriceBases` | `review(isins, inputs, now)`: for each listed bond with a BSE summary, decides, compares with the stored decision and acts (26.6); returns the decisions in force and `PriceBasisCounts`. `@Transactional(propagation = MANDATORY)` |
| `bondyield.application` | `ReviewReportedTradeBases` | Implements `publication.application.PriceBasisReviewer` for the reported-trades publication: reads the inputs of the listed ISINs (section 24.7's two statements) and calls `ReviewPriceBases`. `MANDATORY` |
| `bondyield.application` | `RecordBondYields`, `RecomputeBondYields`, `ContainedCalculation` | Pass each summary's bond decision to the calculator (26.6) |
| `bondyield.adapter.persistence` | `JdbcBondYieldInputs`, `JdbcBondPriceBases`, `BondYieldSql` | Bound parameters only; the statements of 26.6 |
| `publication.application` | `PriceBasisReviewer` (port), `PublishReportedTrades`, `ReportedTradeRepository` (port) | `reviewFor(isins, now)` returns `PriceBasisCounts`; `PublishReportedTrades.publish(accepted, request, now)`: 26.1's transaction |
| `publication.domain` | `ReportedTradeSummary`, `PriceBasisCounts` (records) | One mapped reported-trade row; the decisions per basis, per source and per change (`NEW`, `UNCHANGED`, `SOURCE_CHANGED`, `BASIS_CHANGED`) and the summaries recomputed, for the logs and the metric; `YieldCounts` gains a `PriceBasisCounts` |
| `publication.adapter.persistence` | `JdbcReportedTradeRepository` | The lock and the batch upsert of 26.1 |
| `pipeline.application` | `ReportedTradesHandler` | The dataset handler: source, stage 1, stage 2, `PublishReportedTrades`, metrics after commit (as `BhavcopyHandler`) |
| `admission.domain` | `InputRules.BSE_ICDM_TRADES` | 26.1 |
| `admission.application` | `ReadmitStoredJobs` | Steps 1 and 4 of section 25.2 read only jobs of the selected dataset |
| `contract.domain` | `TextNormalizers.SLASH_DATE_TO_DASH`; the `file.footer` key and `CsvFileReader`'s `bseNote` rule | `slashDateToDash` and the footer rule (26.3, section 5.1) |
| `review.domain` | `JobCounts` | Gains the reported-trades URN with the four CSV counts (section 20.3) |

AGENTS.md's purpose list and contract count change in the PR that adds the dataset (D-1b); no package is added or renamed.

**Delivered by D-1b2a (corrections to the table above).** (1) `PublishReportedTrades.publish(job, accepted, outcome)` takes the claimed job and its final outcome, like `PublishDailyMarketSummaries.publish`, and reads the transaction's time from the injected clock; it returns `PublishedReportedTrades` (rows published, untracked rows, the review's `PriceBasisCounts`, the publication's milliseconds). (2) Stage 2 of the dataset is `mapping.domain.ReportedTradeSummaryMapper`, as `DailyMarketSummaryMapper` is the bhavcopy's. (3) The publication hands the reviewer every locked ISIN; the reviewer reviews only those with a BSE summary (the `PriceBasisReviewer` contract), so that check is tested with `ReviewReportedTradeBases` in D-2b2. (4) `PriceBasisCounts` holds the decisions in force per basis and source pair (`Decision`, only the pairs of 26.4), the count per change and the summaries recomputed, as text, so `publication` names no `bondyield` or `screener` type; ArchUnit's `publicationDoesNotDependOnBondYield` and `publicationDoesNotDependOnScreener` check both. (5) The ports' JDBC adapter is `JdbcReportedTradeRepository` (`lockTracked`, `upsertAll`). (6) Until D-2b2 the reviewer bean is a no-op in `BondYieldConfiguration` returning `PriceBasisCounts.none()`. (7) The dataset URNs are written once, in `shared.domain.DatasetUrns`.

### 26.6 Writes, ordering and idempotency

**The history read** (one statement per transaction, bounded by the window: at most about 250 rows per bond):

```sql
SELECT s.isin, s.trade_date, s.close_price, s.face_value, s.traded_volume, s.number_of_trades,
       r.weighted_average_price
FROM securities_data.security_daily_market_summaries s
JOIN (SELECT isin, max(trade_date) AS latest
      FROM securities_data.security_daily_market_summaries
      WHERE exchange_name = 'BSE' AND isin = ANY(?) GROUP BY isin) l ON l.isin = s.isin
LEFT JOIN securities_data.security_reported_trade_summaries r
  ON r.isin = s.isin AND r.trade_date = s.trade_date AND r.exchange_name = 'BSE'
WHERE s.exchange_name = 'BSE' AND s.isin = ANY(?) AND s.trade_date > (l.latest - INTERVAL '12 months')
ORDER BY s.isin, s.trade_date;
```

It uses the V12 index on `(isin, trade_date DESC) WHERE exchange_name = 'BSE'` and the reported trades' primary key. The window bound is computed in SQL here because it differs per bond; `INTERVAL '12 months'` clips month ends as `VolumePeriod.TWELVE_MONTHS` does (U-YLD-20 checks both agree on 29 February and 31st-day anchors).

**`ReviewPriceBases.review`**, inside a transaction that already holds the listed bonds' row locks (section 24.7):

1. `decisionsFor(isins)` and `evidenceFor(isins)`; decide each bond (26.4).
2. Compare with the stored decision:
   - **none stored** (`NEW`): upsert it. Nothing else: the bond's older records are version 1 and are rewritten by the owner's recompute after the release (section 24.8; requirement AC-7), so the first decision never recomputes history;
   - **same basis and source** (`UNCHANGED`): upsert only when the evidence changed (a count, the slope, its error or `evidence_through`), so the stored row always names the evidence the decision in force was read from;
   - **same basis, another source** (`SOURCE_CHANGED`): upsert, then `relabel` the bond's version 2 records of that basis. No figure changes, because the figures depend on the basis only;
   - **another basis** (`BASIS_CHANGED`): upsert, then recompute **every stored BSE summary of the bond** (`bseSummaries(isin, null)`, as the full recompute of section 24.8) with the new decision through `ContainedCalculation`, and upsert them. Not a window: a window anchored on the latest trade date would depend on which job ran last, and every record of a bond must stand on the bond's one decision (requirement AC-6). The summaries the caller writes itself (the bhavcopy's own file) are left to the caller, so no summary is computed twice.
3. Return the decisions in force (the caller computes its own summaries with them) and the counts.

**Where it runs.** Every write that changes a bond's evidence reviews that bond, under the row lock it already holds and in its own transaction:

| Write | Bonds reviewed | Then |
|---|---|---|
| Bhavcopy (`RecordBondYields.recordFor`, section 24.7) | Every accepted BSE ISIN of the file, after `summaries.upsertAll`, so the file's own day is in the window | The file's records are computed with the decisions in force |
| Reported trades (`PublishReportedTrades`, 26.1) | Every locked ISIN of the file with a BSE summary, after the upsert | Nothing more; a `BASIS_CHANGED` bond was recomputed in step 2, the file's own trade date included |
| NSDL publish (`RecomputeBondYields.recomputeFor`) | The one ISIN, when a yield input changed (section 24.7) | Its window is recomputed with the decision in force, as before; on `BASIS_CHANGED` step 2 has already recomputed every stored summary, the window included, so the window is not computed again |
| Recompute (`RecomputeBondYields.recomputeAll`) | The one ISIN | Every BSE summary of the bond is recomputed with the decision in force; a `BASIS_CHANGED` there recomputes nothing extra, because the run covers everything |

**Ordering of the two jobs of one trade date.** Both are in the group `trade-date:{date}` and run one after the other.

- *`fgroup` first.* The bhavcopy decides without that day's reported prices and writes the day's records. The reported-trades job then decides again with them; on `BASIS_CHANGED` it recomputes every stored summary of the bond, that day included; on `SOURCE_CHANGED` it relabels.
- *`icdm` first.* The reported-trades job stores the prices and reviews the bonds that already have summaries (that day's summary is not stored yet, so that day casts no vote). The bhavcopy then reads the stored reported prices in its history read and decides with them.
- After both commit, the last transaction decided from both inputs, so the stored decision and every record of the bond are the same in either order (I-YLD-11). The one exception is a bond new that day (26.1): when `icdm` runs first it is untracked and that day's reported price is not stored. Jobs of other trade dates may run at the same time: every transaction locks its bonds in ISIN order (the reported-trades job like the bhavcopy) or one bond, so no lock cycle forms and the second waits for the first (section 24.7).

**Idempotency.** A decision is a function of the bond's stored inputs; a record of its summary, inputs, decision and the calculation version. Reprocessing either file (`force`) rewrites identical rows and decisions (`UNCHANGED`); an older file processed late adds its day to the window and decides again from everything stored, and a basis change it causes recomputes every stored summary of the bond (section 24.7); rerunning the recompute rewrites identical values. `computed_at` and `decided_at` are the only fields that change on a rewrite.

**Cost** (requirement: the bhavcopy write path within I-YLD-07's 3 s per file and 1.5 s per bond's 250 summaries, at the median of three warm passes). Per file: one more statement (the history read, at most about 450 × 250 rows), one key read of the decisions and one batch upsert; per bond, the timeline once, one `A` and one cash-flow build check per window day, and one three-term least-squares fit over at most 250 points. That this stays within the gate is not yet measured: task D-2a adds the history read, its adapter and the decisions to I-YLD-07's gated file run, and the plan records the result before D-2b wires them into any write. A `BASIS_CHANGED` bond costs one recompute of all its stored BSE summaries: stored BSE history began less than 12 months ago, so this is the 250-summary case I-YLD-07 gates at 1.5 s for about a year, and it grows by about 250 summaries a year after that (tech debt). The inference of 26.4 changed no decision back on the 46 stored days, so basis changes come from new reported prices and are rare; I-YLD-07 prints the cost of one change separately (26.10). **Fallback** if D-2a's measurement misses the gate: the decision fits at most the latest 120 non-noisy building days and the history read returns only those and the days with a reported price; that changes no rule of 26.4 except the points' cap and is decided before D-2b.

### 26.7 Read API (read OpenAPI 1.10.0)

`yieldToMaturity` (section 20.12) gains `priceBasis` and `priceBasisSource`, the stored record's `price_basis` and `price_basis_source`; both `null` without a record (`NOT_YET_COMPUTED`) and on a version 1 record (whatever the columns hold). `cleanPrice` is the stored clean price: the close price, or, when the basis is `DIRTY` or `ACCRETED`, the close price less the accrued interest (section 24.4). The list rows do not change. 1.10.0 follows `bond-page-data`'s 1.9.0 and is written whole, YAML and JSON twin, by task D-4:

```yaml
ScreenerPriceBasis:
  type: string
  enum: [CLEAN, DIRTY, ACCRETED]
  description: How BSE's close price is quoted for this bond. CLEAN excludes accrued interest, DIRTY includes it, ACCRETED is a cumulative bond whose price holds the interest built up since issue (since 1.10.0, decision 0028).
ScreenerPriceBasisSource:
  type: string
  enum: [SOURCE, INFERRED, DEFAULT]
  description: How the basis was decided. SOURCE from BSE's reported clean prices, INFERRED from the bond's schedule or price path, DEFAULT without evidence (since 1.10.0). DIRTY comes only with SOURCE or INFERRED, ACCRETED only with INFERRED.
ScreenerBondYield:
  required: [..., priceBasis, priceBasisSource]       # added to the existing list
  properties:
    priceBasis: { oneOf: [{ $ref: '#/components/schemas/ScreenerPriceBasis' }, { type: 'null' }], description: Null without a record or on a calculation version 1 record. }
    priceBasisSource: { oneOf: [{ $ref: '#/components/schemas/ScreenerPriceBasisSource' }, { type: 'null' }], description: Null exactly when priceBasis is null. }
    cleanPrice: { type: [number, 'null'], minimum: 0, description: "The clean price, rupees for one bond: the close price, or the close price less accruedInterest when priceBasis is DIRTY or ACCRETED." }
```

The fourth statement of section 20.12 reads the two columns; `BondYield` (`screener.domain`) carries them as the enums of 26.5. The webapp resyncs after the release (bond-screener-web LLD section 5).

### 26.8 Observability

Logs (section 24.9's events gain fields; one new event for the reported-trades job), in the job's logging context:

| Event | Level | Fields |
|---|---|---|
| `Yields recorded` | INFO | As section 24.9, plus `basisClean`, `basisDirty`, `basisAccreted`, `sourceReported`, `sourceInferred`, `sourceDefault` (the decisions in force for the file's bonds), `basisNew`, `basisSourceChanged`, `basisChanged`, `basisRecomputedSummaries` |
| `Yields recomputed` | INFO | As section 24.9, plus the same decision fields for its one bond |
| `Yield recompute batch` | INFO | As section 24.9, plus the per-basis, per-source and per-change counts of the batch |
| `Reported trades published` | INFO | `rows` (published), `untracked` (accepted rows without a security), `footerRecords`, the per-basis, per-source and per-change counts, `basisRecomputedSummaries`, `durationMs` |

No log line holds a price, a reported price or yield, an accrued amount or a slope; the lines above carry counts, not ISINs. A `BASIS_CHANGED` bond's ISIN is logged once at INFO as `Price basis changed` with `isin`, `from`, `to` and `source` (enum names only), so a change can be reviewed.

Metrics (section 23.8), recorded after commit; a failure to record is logged and ignored:

| Metric | Unit | Dimensions |
|---|---|---|
| `YieldPriceBasis` | Count | `Trigger` (`bhavcopy`, `icdm`, `nsdl`, `recompute`), `Basis` (`CLEAN`, `DIRTY`, `ACCRETED`) and `Source` (`SOURCE`, `INFERRED`, `DEFAULT`): one count per decision in force after the transaction; and `Change` (`NEW`, `UNCHANGED`, `SOURCE_CHANGED`, `BASIS_CHANGED`) alone |
| `YieldComputation`, `YieldComputationDuration` | as section 24.9 | `Trigger` gains `icdm` (the summaries a reported-trades job recomputed after a basis change) |
| `JobOutcome`, `RunDuration` | as section 23.8 | `Dataset` gains the reported-trades URN |

No new alarm (requirement). A wrong basis is a data condition, seen on `YieldPriceBasis{Change=BASIS_CHANGED}` and the `Price basis changed` lines; a calculation defect still raises `yield-calculation-errors` (section 24.9), and a failed reported-trades job `JobOutcome{Outcome=FAILED}`'s existing alarm.

**Delivered by D-1b2 (the reported-trades line).** `Reported trades published` is logged by `ReportedTradesHandler` once the publication has committed, as `rows`, `untracked`, `footerRecords`, then the decision fields of `Yields recorded` (`basisClean`, `basisDirty`, `basisAccreted`, `sourceReported`, `sourceInferred`, `sourceDefault`, `basisNew`, `basisSourceChanged`, `basisChanged`, `basisRecomputedSummaries`; `UNCHANGED` decisions are not a field) and `durationMs`, the publication's time. Until D-2b2 the reviewer is the no-op, so every decision field is 0. `JobOutcome` and `RunDuration` take the dataset URN as `Dataset` from the job, so the reported-trades URN needed no code.

**Runbook: a bond's basis looks wrong.** Read the bond's details (`yieldToMaturity.priceBasis` and `priceBasisSource`). `DEFAULT` means no evidence decided; `SOURCE` and `INFERRED` name the step of 26.4. The evidence is in `security_price_bases` (no public route; the harness of 26.10 reproduces a decision offline from the files). A wrong decision is fixed by a threshold change (a calculation version, a decision record and a recompute), never by editing the row.

### 26.9 Configuration

| Setting | Value | Status |
|---|---|---|
| Evidence window | 12 months back from the bond's own latest BSE trade | design value |
| Reported-price votes: minimum accrued `a`, clean band, dirty band, decision | 1.0 per ₹100; `|r| ≤ 0.35`; `|r − 1| ≤ 0.35`; at least 2 votes and at least 2 : 1 | design values, constants in `PriceBasisDecider`; measured by the validation of 26.10 before D-2b |
| Inference: noisy day, minimum points, boundary, model, bands, agreement | `number_of_trades ≤ 1` and `traded_volume ≤ 1`; 8; two accrual periods with 2 points each; `c = α + γ·t + β·a`; `β ± 2σβ` inside `0.7…1.3` or `−0.3…0.3`; no opposing vote | design values, constants in `PriceBasisDecider`; measured by the validation of 26.10 before D-2b |
| Cumulative rule: regular-period limit, implied-rate limit | 375 days; 0.50 a year (`YieldRange`'s upper bound) | design values (section 24.3) |
| Fetch schedule of `daily-icdm` | `cron(5 20 ? * MON-FRI *)`, Asia/Kolkata | fetch configuration, known |

### 26.10 Tests and validation

`docs/engineering/testing-strategy.md`, "Price basis": U-YLD-17 to U-YLD-26, U-CSV-15, U-CON-07, U-ADM-10, U-SCR-41, I-YLD-09 to I-YLD-13, I-CSV-11, I-ADM-09, I-DB-09 and I-READ-13; extended U-YLD-06, U-YLD-13, I-YLD-07, I-YLD-08, I-DB-01, U-ADM-07, I-ADM-08 and U-ARCH-02.

**Validation against BSE's yields (AC-8).** An offline harness, not a gate of CI's correctness: `src/test/resources/fixtures/yield/price-basis/` holds `extract_inputs.py` (Python 3 standard library, run with `python3 -I` from that directory against archive and NSDL folders passed as arguments, never from inside them), the extracted `inputs.csv` (per bond and trade date: the `fgroup` close, face value, volume, trades and turnover, the reported price, yield and LTP; per bond: allotment and redemption dates and each NSDL `SCHEDULE` cash flow with its record date and recording order) and a `README.md` with the command and the results. `PriceBasisValidationTest` (U-YLD-26) reads `inputs.csv`, builds each bond's `YieldInputs` and window from it, runs the real `PriceBasisDecider` and `BondYieldCalculator`, and writes `target/price-basis-validation.md` with:

1. **Population (c), the target** (owner's choice, accepted at G2 on 2026-12-22, plan Q1): every bond and day in both files whose `fgroup` close is within 0.25 per ₹100 of BSE's weighted average price, or of that price plus the exact accrued interest `a`, whatever basis was decided. On it: the median absolute difference between the version 2 XIRR on the `fgroup` close and BSE's weighted average yield, the share within 25 bp, and the same for the version 1 rules. The owner's target (median ≤ 10 bp, at least 80% within 25 bp) is the test's assertion on this population.
2. **Basis agreement on (c)**: the share of (c) whose decided basis is the one whose price the close is nearer to (`CLEAN` nearer `w`, `DIRTY` or `ACCRETED` nearer `w + a`), with the disagreeing bonds listed.
3. **Inference holdout**: each bond with a `SOURCE` decision is decided again with its reported prices withheld (steps 2 and 4 only) and compared with the `SOURCE` decision: agreements, disagreements, undecided. The thresholds of 26.4 are frozen only after this is read (26.4, "Thresholds").
4. **Vote distribution**: the histogram of `r` with exact `a` from NSDL schedules, so the bands of step 3 are checked on real data.
5. **Population (a)**: every bond and day in both files, the same figures as 1, reported beside it, not asserted.
6. Per decision step: the number of bonds it decided; and the list of bonds beyond 25 bp with their basis and source.
7. **Range step, always reported** (plan Q3 (B), not part of the rule): the bonds it would decide `DIRTY` (at the latest building day, the XIRR on `CLEAN` is out of range, the XIRR on `DIRTY` is in range, `a ≥ 1.0`, and no vote opposes), computed offline from the harness's two XIRRs; their count, and how many of them a `SOURCE` decision contradicts. Adopting the step is a requirement change decided at R-VALIDATE, implemented in D-2b (or in a follow-up to D-2a merged before D-2b).
8. **The AC-5 bond**: `INE027E07AL1`'s decision on the backfilled data, with its votes per day (plan Q3 (C)).

**How it runs.** `PriceBasisValidationTest` is excluded from the default unit run (`make test-unit`, CI's `ci passed`), so a missed target never fails CI; task D-3 adds its own `make` target for it (listed in AGENTS.md in that PR), which D-3 and the owner run to produce the report. The README copies the report, and the plan's progress log records it **before D-2b merges** (R-VALIDATE: the target on population (c) met on this report, and the owner's spot check of 10 bonds against BSE's site, which may use the harness's version 2 yields). **If the target is missed**, D-2b does not merge; the owner decides, from the report, between changing thresholds (free before D-2b, 26.4), removing step 4, changing the population or target (a requirement change) or stopping. R-RECOMPUTE still follows D-2b. The inputs come from the owner's read-only copies (plan, R-DATA, two parts): the retained archives and the stored `fgroup` files under `runs/*/raw/debt-bhavcopy/` of every stored day; the stored `icdm` files of the backfill runs (`runs/*/raw/icdm-trades/*/BSE_icdm*.csv`, R-ICDM-BACKFILL, which therefore precedes D-3); the NSDL files; and the two local archives of 21 September and 1 October 2026. `extract_inputs.py` reads `fgroup` from an archive or a stored `fgroup` file, and `icdm` from an archive or a stored `icdm` file, whichever a day has. With reported prices for every stored day, population (c), the vote distribution and the holdout cover every stored day of every bond that BSE reported, not only the two local days. No figure of this report has been computed yet; the 26.4 figures on the 46 stored days use stored `fgroup` files only.

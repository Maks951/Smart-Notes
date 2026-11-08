# Production plan (no production implementation)

## 1. Product scope and acceptance

Owner: product lead + frontend. Decide target geography and customer: individual student, university or teacher. MVP: audio import/recording, transcript, structured notes, Q&A, editing, export, history. Separate screen capture consent from audio processing. Track time to first saved note, successful sessions, weekly return, retained users and willingness to pay. Pilot on 20–30 real lectures with permission; test noise, accents, formulas and multiple speakers. Define numerical quality targets from this baseline before paid launch. Compare notes with teacher-reviewed reference material; measure omissions and unsupported claims, not just fluent text.

## 2. Target architecture

Owner: backend. Electron records locally and uploads permitted media; account identity and provider secrets reside server-side. HTTPS API handles user actions and returns job IDs. PostgreSQL stores users, jobs, notes, quotas and billing events. Object storage holds audio/slides with retention rules. Durable queue feeds separate transcription and LLM workers. Store progress, retry attempts and outputs; use idempotency keys for uploads, jobs and billing. Short jobs must not wait behind one giant lecture. Add cancellation, deadlines and replay from last persisted stage.

Decide explicitly local STT versus cloud STT. Local lowers server compute and audio exposure but needs stronger device support. Cloud simplifies client hardware at the cost of uploads, processing and data obligations. Benchmark both before committing. Keep LLM adapter interface so provider can change without editing UI/business logic. Model self-review is not independent verification; use references or mark uncertainty.

## 3. Deployment

Owner: infrastructure. Separate development/staging/production accounts and secrets. Start with a small API deployment, managed or separately operated PostgreSQL, object storage, queue and worker host. Containerize services, terminate HTTPS at ingress, health/readiness probes, graceful drain. Add CI checks, dependency audit, secret scan, build artifacts, versioned migrations, staged release and rollback. Avoid a complex orchestration platform until operational needs justify it. Electron gets signed installers and verified updates; never ship the service's shared API key in desktop code.

## 4. Scaling and reliability

Owner: backend + infrastructure. API replicas remain stateless; queue and progress are shared durable services. Scale STT workers using GPU utilization and wait time, LLM workers using provider quotas and job age. Uvicorn workers are not background-job workers; each process can duplicate loaded model RAM. Use per-user concurrency, fair scheduling, maximum lecture length, backpressure and bounded buffers. Apply exponential retry only to safe failures; distinguish ambiguous paid timeouts from requests never accepted. Dead-letter queue, manual replay and incident dashboard.

Agree SLOs for availability, queue delay and completion time after pilot; set alerts and escalation owner. Define RPO/RTO for database and objects; routinely restore backups into staging. Trace one lecture through all stages with IDs, without copying speech/credentials into logs. Track auth failures, model timeouts, token consumption, failed cleanup and silent capture failures.

## 5. Data and security

Owner: backend/security. Account login, tenant isolation on every object/job, expiring upload URLs, file type/size validation, quotas, encryption in transit/at rest and secret rotation. Never trust renderer IPC inputs or model output as executable instructions. Prevent HTML/script injection in notes. Set retention separately for audio, slides, transcripts, metadata and backups; implement deletion and export. Consent screen must clearly identify what leaves the device. Protect university institutional accounts and handle minors only after policy review. Threat-model local capture and cloud processing separately.

## 6. Legal and commercial readiness

Owner: product + qualified counsel in launch jurisdictions. Before launch identify legal entity, geography, categories of data, processing purposes, legal basis, processors/subprocessors and transfer map. Review permission to record participants, lecturer copyright and university rules; a checkbox alone does not establish all rights. Prepare privacy notice, terms, subscription/renewal/cancellation/refund policies, incident process and requests for access/deletion. Check dependency/model licenses and commercial provider contract.

For Russia assess current 152-FZ obligations, operator notifications, localization and cross-border transfer for the actual chosen topology. For EU customers assess GDPR applicability, roles, DPA, retention and cross-border safeguards. Do not assume voice is automatically biometric data: purpose of processing matters. Check provider retention/training policies and subcontractors. Payment flows require review of receipts/tax obligations and subscription consent under applicable rules. No legal clearance is implied by this plan.

Sources to revisit with counsel before launch:
- https://mintrud.gov.ru/docs/laws/130
- https://eur-lex.europa.eu/eli/reg/2016/679/oj
- GigaChat commercial terms and tariff at time of contract.

## 7. Subscription economics

Owner: product + finance + backend. Instrument real paid usage before pricing.

Cost per lecture = STT compute/API + text input/output tokens + image processing + storage + bandwidth + expected retry cost.
Monthly contribution per paid user = revenue excluding relevant taxes - payment fees/refunds - variable processing/storage/support cost.
Break-even paid users = monthly fixed costs / positive monthly contribution per user.

Use actual vendor invoices and measured lecture samples; the plan does not assert current prices. Compute scenarios for median, heavy (p95) and extreme users, free-tier abuse, low/high currency rates, provider price changes, duplicate requests and image-heavy lectures. STT self-hosting must include idle GPU time, not just active inference.

Start with a small free trial, a paid plan with included audio minutes and a defined image/LLM budget, plus prepaid overage packs. Avoid unlimited heavy processing. Enforce quota reservations at job admission and settle actual usage afterward; release reservations on cancellation/failure according to published policy. Payment webhooks are verified and idempotent; record entitlement changes in a ledger. Price only after gross-margin and willingness-to-pay experiments. Track conversion, retention, churn, ARPPU, contribution margin, CAC payback; use LTV estimates only after stable retention data exists.

## 8. Release gates

Internal alpha: localhost acceptance passed, captured keys rotated, explicit capture consent.
Closed beta: durable jobs, tenant isolation, limits, restore drill, privacy documents, quality baseline and cost metering ready.
Paid pilot: commercial provider agreement, billing/refund/cancellation verified, measured positive contribution in expected usage bands, support owner assigned.
Public release: load and fault tests, monitored SLOs, tested rollback, signed desktop updates and deletion flow. Expand geography and features only after reassessing cost and legal obligations.

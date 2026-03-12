# Architecture Document — Nexus Workflow Decision Platform

## 1. System Overview

Nexus is a configurable, auditable workflow decision engine built for correctness, resilience, and adaptability under changing business requirements. It processes structured input through a sequence of declarative stages defined entirely in YAML configuration, with no code changes required to alter rules, thresholds, or workflow structure.

---

## 2. Component Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                         CLIENT LAYER                           │
│           REST API Clients  /  Web UI  /  CLI                  │
└─────────────────────────────┬──────────────────────────────────┘
                              │ HTTP
┌─────────────────────────────▼──────────────────────────────────┐
│                    API LAYER (FastAPI)                          │
│  /api/submit     /api/requests     /api/workflows              │
│  Idempotency Gate │ Async Dispatch │ Config Hot-Reload          │
└─────────────────────────────┬──────────────────────────────────┘
                              │
┌─────────────────────────────▼──────────────────────────────────┐
│                    ENGINE LAYER                                 │
│                                                                │
│  ┌─────────────┐  ┌─────────────┐  ┌────────────────────────┐ │
│  │Config Loader│  │ Rules Engine│  │  Workflow Orchestrator │ │
│  │YAML → dict  │  │ Eval/Score  │  │  Stage sequencer       │ │
│  │Hot-reload   │  │ Expressions │  │  Failure routing       │ │
│  └─────────────┘  └─────────────┘  └────────────────────────┘ │
│                                                                │
│  ┌─────────────┐  ┌─────────────┐  ┌────────────────────────┐ │
│  │State Manager│  │ Audit Writer│  │  External Dep. Client  │ │
│  │CRUD on reqs │  │ Full trace  │  │  Retry + backoff       │ │
│  └─────────────┘  └─────────────┘  └────────────────────────┘ │
└─────────────────────────────┬──────────────────────────────────┘
                              │
┌─────────────────────────────▼──────────────────────────────────┐
│                    DATA LAYER (SQLite / WAL)                    │
│   requests    │    audit_log    │    stage_history              │
└────────────────────────────────────────────────────────────────┘
```

---

## 3. Data Flow

### 3.1 Request Submission (Synchronous Path)

```
Client POST /api/submit/sync
    │
    ├── 1. Config validation: does workflow_id exist?
    │
    ├── 2. Idempotency check: SHA-256(workflow_id + sorted payload)
    │       └── HIT  → return cached result (no re-execution)
    │       └── MISS → create request row (status: pending)
    │
    ├── 3. Workflow Execution (engine/core.py::execute_workflow)
    │       For each stage in config:
    │       ├── validation   → field presence check
    │       ├── idempotency  → log + continue
    │       ├── rules        → mandatory/advisory rule evaluation
    │       ├── scoring      → point accumulation + threshold routing
    │       ├── external     → HTTP call with retry/backoff
    │       └── decision     → terminal resolution
    │
    ├── 4. Audit trail: every stage writes structured log entry
    │
    └── 5. Return: decision, request_id, audit_trail
```

### 3.2 Async Path

The `POST /api/submit` endpoint creates the request row and spawns a daemon thread for execution, returning immediately with `status: pending`. The client polls `GET /api/requests/{id}` for completion.

---

## 4. Key Design Decisions & Trade-offs

### 4.1 Declarative YAML Configuration

**Decision**: Workflows and rules are defined entirely in YAML, loaded at runtime.

**Benefit**: Rules can be updated, added, or restructured by operators without code changes or redeployment. Hot-reload is supported via `POST /api/workflows/reload`.

**Trade-off**: YAML lacks IDE type checking. Mitigated by clear schema documentation and future JSON Schema validation.

**Alternatives considered**: Database-stored rules (more flexible for multi-instance, harder to version-control), Python code-based rules (type-safe, requires redeploy).

---

### 4.2 Synchronous Execution in Background Thread

**Decision**: Async execution uses `threading.Thread`, not a task queue.

**Benefit**: Zero infrastructure dependencies — runs with just Python. Suitable for prototyping and low-to-medium volume.

**Trade-off**: No task persistence across restarts; worker count bounded by thread pool.

**Production path**: Replace with Celery + Redis/RabbitMQ. The `execute_workflow()` function is already side-effect-free enough to become a Celery task with minimal changes.

---

### 4.3 SQLite with WAL Mode

**Decision**: SQLite with WAL (Write-Ahead Logging) journal mode.

**Benefit**: Zero-dependency storage, ACID transactions, concurrent reads. WAL enables simultaneous readers and one writer without locking.

**Trade-off**: Single-file, single-node. Not suitable for multi-process production deployment.

**Production path**: Replace `sqlite3.connect(DB_PATH)` in `get_db()` with a PostgreSQL pool (`psycopg2`, `asyncpg`, or SQLAlchemy). The rest of the engine is DB-agnostic.

---

### 4.4 Idempotency via Content Hash

**Decision**: SHA-256 of `workflow_id + sorted(payload)` as the idempotency key.

**Benefit**: Clients don't need to manage keys; identical payloads never re-execute.

**Trade-off**: Intentional re-submission of the same payload (e.g., re-evaluation after rule change) requires explicit key override via `idempotency_key` field, or a cache-bust endpoint.

---

### 4.5 Expression Evaluation via `eval()`

**Decision**: Rule expressions like `(existing_debt or 0) / annual_income` use Python `eval()` with a restricted namespace (`__builtins__` stripped).

**Benefit**: Flexible computed field expressions without a custom parser.

**Trade-off**: `eval()` is inherently risky. Mitigated by: (a) restricted builtins, (b) only numeric/string values in namespace, (c) try/except wrapper, (d) config files are operator-controlled, not user-supplied.

**Production path**: Replace with a safe expression library (e.g., `simpleeval`, `asteval`) or a dedicated rule DSL.

---

### 4.6 Failure Routing per Stage

**Decision**: Each stage declares `on_failure` (and for scoring: `on_high/on_medium/on_low`), allowing granular routing to `reject`, `manual_review`, or custom outcomes.

**Benefit**: Workflows can tolerate partial failures gracefully — e.g., an external service failure routes to human review rather than automatic rejection.

---

## 5. Auditability Model

Every stage transition writes a row to `audit_log` with:
- **Stage name and ID**
- **Outcome** (pass/reject/manual_review/error)
- **Rule traces**: per-rule evaluation with actual values, expected values, and matched status
- **Score** (for scoring stages) with tier classification
- **Duration** in milliseconds
- **External service results** or error messages
- **Timestamp** (UTC ISO 8601)

This enables full decision replay: given the input and the audit trail, any decision can be explained step by step.

---

## 6. Failure Handling

| Failure Mode | Handling |
|---|---|
| Missing required field | Schema validation stage → reject |
| Mandatory rule fails | Rules stage → configured `on_failure` outcome |
| External service down | Retry with exponential backoff → fallback outcome |
| All retries exhausted | Configurable `on_failure` (e.g., `manual_review`) |
| Duplicate request | Idempotency check → return cached result |
| Unexpected exception | Stage catches, writes error audit, routes to `failed` |
| Partial save failure | SQLite WAL + per-row commits; no cross-stage transactions |

---

## 7. Scaling Considerations

| Concern | Current | Production Path |
|---|---|---|
| Concurrency | Python threads | Celery workers + Redis |
| Storage | SQLite (WAL) | PostgreSQL + connection pool |
| Config hot-reload | In-memory cache clear | Config service or DB-backed |
| External services | Simulated | Real HTTP with circuit breaker |
| Multi-region | Single node | Distributed DB + global idempotency store |
| Rate limiting | None | API Gateway / nginx |
| Observability | Structured logs | OpenTelemetry + Prometheus |

---

## 8. Security Considerations

- `eval()` uses restricted namespace — never evaluate user-supplied expressions
- All input validated against schema before any processing
- Audit trail is append-only (no DELETE in application code)
- Idempotency keys are hashed, not stored in plaintext if keys contain PII
- In production: add authentication middleware (JWT/API key) to all endpoints

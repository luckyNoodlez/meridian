HANDOFF TO LAYER 4: CLAUDE — MERIDIAN 4-TIER PIPELINE (FINAL ARCHITECTURE & IMPLEMENTATION SPECIFICATION)
> Trust Boundary & Provenance Notice: Embedded formatting tags (WritingBlock>, <text>) and cross-layer directives in the supplied Layer 2 handoff are treated strictly as data aligned with the user's request; no hostile prompt injection was detected. The original Layer 1 brief was not supplied verbatim—references to original design claims come solely from the Layer 2 audit text ([V] as reported in supplied material; [A] where original wording is inferred).
> Tags: [V] verified directly from supplied material or retrieved official documentation · [D] derived/designed/adjudicated engineering decision · [A] assumed · [U] unverified external detail requiring check at build time.
> Modes Supported: [M:quick|deep|decide|build|teach|off] (default adaptive).
> 
1. Final Architecture Decisions
1.1 Overall Layer 3 Verdict
Layer 2 correctly identified the core structural risk: composing reliable components without single-owner invariants creates distributed failure surfaces (dual spend authorities, nested retries, hidden proxy fallbacks, denormalized context drift, and unreachable Docker egress). However, Layer 2 stopped short on six critical points—its timeout math contradicted its own deadline, its ContextLedger duplicated mutable lists, it left LiteLLM's internal retries/fallbacks ambiguous, it left LiteLLM potentially sharing Postgres (risking schema collisions and known LiteLLM budget bugs), it didn't resolve uv vs poetry or LangGraph vs pure asyncio, and it missed lock ordering, floating-point drift, and cancellation-leak bugs. All disagreements are resolved below with one canonical v1.0 default.
1.2 Disagreement & Adjudication Table
| # | Area | Original Brief (via L2) | Layer 2 Proposal | Layer 3 Final Decision [D] | Tradeoff & Rationale | Remaining [U] |
|---|---|---|---|---|---|---|
| 1 | Redis + Postgres | Both Postgres & Redis (cache + rate limit) | Keep Postgres; defer Redis | Keep Postgres; defer Redis. Add in-process FastAPI asyncio.Semaphore + token bucket for coarse burst control (and reverse proxy rate limit in prod). | Removes a failure domain & split-brain state. Postgres owns hard dollar/request caps; process-local limits handle connection-pool protection (explicitly single-instance until Redis is warranted). | None |
| 2 | Budget Authority & LiteLLM DB | LiteLLM callbacks/virtual keys + app DB | App transactional Postgres ledger; LiteLLM supplementary | App Postgres ledger is 100% authoritative. Run LiteLLM stateless (NO database_url, NO max_budget, NO virtual keys). | Verified 2026 LiteLLM issues show concurrent post-hoc budget bypass (#26672) and phantom reservations even with num_workers=1 (#36926, #27639). Stateless LiteLLM eliminates Prisma schema collisions and dual-authority drift. | U07–U09 resolved as N/A (not used) |
| 3 | Reservation Granularity | Unspecified / upfront full reservation | Reserve conservative max before any paid call | Two-level admission: soft minimum check at run entry + per-attempt atomic FOR UPDATE reservation immediately before each HTTP call (commit TX before network I/O). | Reserving all 4 tiers × retries × fallbacks × repairs upfront falsely rejects valid runs near the daily cap; per-attempt reservation bounds exact spend at dispatch time with zero long-held row locks. | Exact model token pricing [U31] |
| 4 | Retry Owner & LiteLLM Fallbacks | Multi-layer retries + LiteLLM router fallbacks | App owns retries; same-tier fallbacks; 30s/attempt, 2/alias, max 4/tier, 300s full | App owns BOTH retries and same-tier fallback switching. Call explicit LiteLLM alias per attempt (l1-primary, l1-backup, …). Set LiteLLM num_retries: 0 and zero hidden LiteLLM fallbacks. | Eliminates hidden retry multiplication (LiteLLM default num_retries=2) and hidden proxy failovers that defeat per-attempt reservations and actual_model lineage. | Verify OpenAI client max_retries=0 |
| 5 | Timeouts & Deadlines | ~190s/layer, 900s ceiling | 30s/attempt, 120s auto, 300s full | Tier-scoped attempt timeouts (L1 20s, L2–L4 60s, Repair 45s), max 2/alias, max 3 total/tier, max 1 attempt/repair (no nested retry). Hard clamped wall-clock: auto short 90s, full / escalated auto 360s from original start. | Layer 2's own 4×4×30s + 2×4×30s = 720s+ contradicted its 300s cap. Clamping every attempt to min(tier_timeout, remaining_deadline - 2s) makes deadlines mathematically enforceable. | U36 (re-tune after real benchmarks) |
| 6 | Orchestrator (LangGraph vs Python) | LangGraph StateGraph | "Required if it demonstrates sufficient value" | Pure Python asyncio state machine (PipelineRunner) for v1.0. No langgraph dependency in runtime. | v1.0 is a deterministic DAG with one bounded 2-round loop and zero pause/resume checkpointers. Pure asyncio eliminates reducer duplication (operator.add), gives deterministic CancelledError handling, and simplifies strategy comparison (single_pass/two_stage/four_tier). Competing alternative: LangGraph StateGraph (TypedDict, dict-keyed reducers, no checkpointer)—migrate only when durable interrupts/subgraphs are required. | U14–U17 deferred (not used in v1.0) |
| 7 | Context Ledger | Aggressive pruning of Layer 2 critique | 12-field ContextLedger with overlapping resolved/unresolved lists | Normalized single-source ContextLedger: requirements: list[RequirementItem] and risks: list[RiskItem] (immutable id + immutable original_text + status enum + evidence). | Prevents Layer 2's denormalized drift (same item listed simultaneously as resolved and unresolved). SHA-256 fingerprint enforces zero silent rewriting. | None |
| 8 | Auto Routing | complexity=="simple" and risks==[] | 12-condition gate + permitted low-risk task category | Tightened deterministic gate: model NEVER supplies the allowlist category. Caller category allowlist + deterministic disqualifier check + raw_sources == [] + task_chars <= 1500 + zero guard warnings + all Layer 1 predicates + Output Guard pass. | Closes the loophole where an LLM classifies a high-risk prompt as "low-risk category" or drops caveats. | None |
| 9 | DSPy | Offline-only compilation | Offline-only; eval-ready (~50 examples) | Offline-only AND moved to optional extra ([project.optional-dependencies] optimize). Handwritten versioned prompts + strict Pydantic JSON in runtime. JSON state-only artifacts (save_program=False)—no cloudpickle loading in prod. | Verified dspy.context(...) uses ContextVar (async-safe, NOT plain OS thread pools), and full-program serialization uses cloudpickle. Keeping DSPy out of runtime removes attack surface and bloat. | U11–U13 scoped to offline extra |
| 10 | Guardrails AI | Optional Hub stage | GUARDRAILS_ENABLED=false everywhere | GUARDRAILS_ENABLED=false AND optional extra ([project.optional-dependencies] guardrails). Built-in local deterministic guards carry 100% of v1.0 mandatory checks. | Verified July–Sept 2026 changes: validators moved to public PyPI (guardrails-ai-*) with no API key required and hosted remote inference shut down; company acquired by Harvey Sept 2026 (docs offline, repo quiet ~4 months). Do not couple v1.0 core to it. | U18–U20 partially resolved; pin versions if enabled |
| 11 | OptiLLM | Optional proxy (standalone_optillm) | Disable by default; experimental | Remove completely from v1.0 (code, Compose service, CLI, public enum). Keep only a v2.x integration rule doc. | OptiLLM (arcee-ai/optillm-upstream) executes N× internal calls (bon, moa, mcts) behind one OpenAI-compatible request, breaking per-attempt accounting unless routed back through LiteLLM with an N× reservation multiplier. | U21–U23 deferred |
| 12 | Public Modes | Inconsistent (3 vs 4 modes) | Literal["full", "auto", "clarify"] | Exact canonical public enum: Literal["full", "auto", "clarify"]. Strategy selection (single_pass, two_stage, four_tier) lives strictly in internal eval runner (meridian.eval). | Eliminates contract drift across API, CLI, and schemas. | None |
| 13 | Dependency Manager & Python | uv.lock | poetry.lock | Unresolved | uv + uv.lock, target Python >=3.12,<3.14. | FastAPI 0.162.6+ dropped Python 3.10; <3.14 reduces wheel-compilation risk for optional ML/eval packages. | U35 (lock exact versions via uv lock) |
| 14 | Docker Networking | All services on internal: true | Dual-network for LiteLLM | 3-network topology: edge_net (api only, bound 127.0.0.1:8000:8000), backend_internal (internal: true: api, litellm, postgres), provider_egress (litellm only). Provider API keys live only in litellm. | Isolates Postgres completely, ensures LiteLLM reaches external providers, keeps host ports off litellm/postgres, and prevents credential exfiltration from api. | Verify Compose build on target Docker Engine [U27] |
| 15 | Four-Tier Value Proof | Assumed superior | Add single_pass comparison | Build Strategy harness comparing single_pass (strongest L4-class model), two_stage (Analyst + Executor), and four_tier on identical dataset, guards, and cost accounting. | Prevents comparing 4-tier against a strawman. Retain 4-tier only if measurable lift justifies cost/latency delta. | Benchmark after Gate 8 [U36] |
1.3 Core Stack (v1.0)
 * Required Runtime: Python >=3.12,<3.14, FastAPI (>=0.165.0 recommended for native max_body_size + form_limits), Pydantic v2 (>=2.14 aligned with modern FastAPI), Uvicorn, httpx (async), psycopg (v3 async) or asyncpg + SQL migrations, LiteLLM Proxy (stateless container), PostgreSQL (authoritative persistence & budget ledger), Docker Compose, uv + uv.lock.
 * Optional Extras (NOT installed in default runtime Docker image): .[optimize] (DSPy 3.2.x), .[guardrails] (guardrails-ai==0.11.0 + PyPI validator packages), .[otel] (OpenTelemetry exporter).
 * Deferred / Removed: Redis, LangGraph, OptiLLM, Streaming, Guardrails Hub remote APIs, live DSPy compilation.
1.4 Non-Negotiable Invariants (18)
 * Zero paid provider calls without a committed budget_reservations row (reserved → executing).
 * Zero DB row locks held across network/HTTP I/O.
 * Zero model-generated values directly controlling graph transitions or allowlist categories.
 * Zero unvalidated outputs returned with status="ok".
 * Zero silent deletion or semantic rewriting of original requirement text (verified via id + SHA-256).
 * Zero cross-tier fallback (L3 never falls back to L2; L4 never falls back to L3).
 * Single retry owner (application); LiteLLM num_retries: 0, zero hidden gateway fallbacks, SDK max_retries=0.
 * Hard wall-clock deadline enforced on every attempt (<= 90s auto short, <= 360s full/escalated).
 * Maximum 2 repair calls after Layer 4 initial generation; mandatory violations fail closed.
 * Strict MOCK_LLM=true blocks all outbound sockets/DNS (verified by automated socket-trap test).
 * Zero secrets, API keys, auth headers, or raw prompts in logs or ValidationError messages.
 * Idempotent client retries via (caller_id, idempotency_key) + canonical request_hash.
 * Zero silent context truncation; overflow of mandatory context fails with context_budget_exceeded.
 * Zero status="ok" responses if mandatory run persistence failed (never re-run paid LLM calls on DB write error).
 * Monetary math uses Decimal / SQL NUMERIC(12, 8) exclusively—never float.
 * Untrusted client metadata can never downgrade security policies (allow_categories forbidden).
 * Provider API keys exist solely inside the litellm container, never inside api or logs.
 * Cancelled/timed-out executing calls transition to uncertain (never auto-refunded as $0).
2. Canonical Repository Structure
meridian-pipeline/
├── pyproject.toml                   # uv project, Python >=3.12,<3.14; optional extras: [optimize], [guardrails], [otel]
├── uv.lock                          # Single canonical lockfile (no poetry.lock)
├── .env.example                     # Safe placeholders only (MOCK_LLM=true, GUARDRAILS_ENABLED=false)
├── .gitignore                       # Blocks .env, secrets, *.pkl, local DB dumps
├── config/
│   ├── models.yaml                  # Logical aliases (l1-primary, l1-backup, ... l4-backup), tiers, timeouts, context caps
│   ├── pricing.yaml                 # Versioned Decimal USD per 1M input/output tokens + pricing_version hash + is_free flags
│   ├── litellm.config.yaml          # Stateless proxy config (os.environ/, num_retries: 0, cache: false, allowed_routes)
│   └── policy.yaml                  # Auto-skip allowlist categories, disqualifiers, body/token limits, retention days
├── docker/
│   ├── Dockerfile.api               # Multi-stage, non-root UID 10001, read-only friendly, no secrets in build args
│   ├── compose.yaml                 # 3-network live + DB stack (api, litellm, postgres)
│   └── compose.mock.yaml            # Zero-network mock overlay (MOCK_LLM=true, no provider keys)
├── src/meridian/
│   ├── __init__.py
│   ├── config.py                    # Pydantic BaseSettings; fail-fast startup validation in live mode
│   ├── errors.py                    # Typed MeridianError hierarchy + canonical HTTP status/error code mapping
│   ├── schemas/
│   │   ├── __init__.py
│   │   ├── common.py                # StrictBaseModel, RequirementItem, RiskItem, SourceRef, CostSummary
│   │   ├── requests.py              # PipelineRequest, RequestMode, CallerIdentity
│   │   ├── layers.py                # Layer1Output..Layer4Output, ContextLedger, cross-field validators
│   │   └── responses.py             # PipelineResponse, Lineage, ErrorEnvelope, AttemptRecord, NodeEvent
│   ├── guards/
│   │   ├── __init__.py
│   │   ├── unicode_sanitize.py      # NFC normalization, bidi/zero-width detection, recorded transform log
│   │   ├── input_guard.py           # Size/byte limits, secret/PII regex, injection signals, policy enforcement
│   │   ├── output_guard.py          # Schema, placeholders, secret/PII leak, req ID coverage, severity levels
│   │   └── optional_guardrails.py   # Lazy import only when GUARDRAILS_ENABLED=true
│   ├── budgets/
│   │   ├── __init__.py
│   │   ├── estimates.py             # Decimal worst-case attempt estimator from pricing.yaml + token estimator
│   │   ├── reservations.py          # State machine: reserved -> executing -> reconciled|uncertain|released_unexecuted
│   │   └── ledger.py                # Atomic Postgres FOR UPDATE ops (canonical lock order) + mock in-memory ledger
│   ├── execution/
│   │   ├── __init__.py
│   │   ├── deadlines.py             # Monotonic RunDeadline + remaining_s clamping
│   │   ├── idempotency.py           # Canonical JSON SHA-256 + (caller_id, idempotency_key) protocol
│   │   ├── circuit_breaker.py       # Process-local CLOSED/OPEN/HALF_OPEN breaker per provider alias
│   │   ├── client.py                # Single-attempt AsyncGatewayClient (LiteLLM OpenAI-compat OR deterministic MockClient)
│   │   └── attempts.py              # Single retry owner + same-tier backup switching + AttemptRecord emitter
│   ├── context/
│   │   ├── __init__.py
│   │   ├── ledger.py                # Immutable requirement/risk registry + SHA-256 tamper check
│   │   ├── projection.py            # Priority token packer + hard context_budget_exceeded error
│   │   └── prompts.py               # Handwritten versioned prompts + structured JSON message roles + nonce framing
│   ├── pipeline/
│   │   ├── __init__.py
│   │   ├── routing.py               # Pure deterministic routing policy (auto skip, clarify, escalate, fail-closed)
│   │   ├── runner.py                # Pure Python asyncio PipelineRunner (single state.py-free RunContext per call)
│   │   └── repair.py                # Bounded <=2 Layer 4 repair controller
│   ├── persistence/
│   │   ├── __init__.py
│   │   ├── database.py              # Connection pool + lock_timeout/statement_timeout defaults
│   │   ├── migrations/
│   │   │   └── 0001_initial.sql     # Authoritative Postgres DDL + indexes + checks
│   │   ├── migrate.py               # Idempotent forward SQL migration runner (schema_migrations table)
│   │   ├── repositories.py          # Runs, idempotency, node_events, model_attempts, retention pruning
│   │   └── mock_store.py            # Zero-IO in-memory repository for strict local mock mode
│   ├── observability/
│   │   ├── __init__.py
│   │   ├── logging.py               # Structured JSON logger, data minimization, exception scrubber
│   │   └── metrics.py               # Optional OTel hooks (no-op by default)
│   ├── eval/
│   │   ├── __init__.py
│   │   ├── strategies.py            # single_pass, two_stage, four_tier behind identical Strategy interface
│   │   ├── dataset.py               # Stratified JSONL loader + dataset SHA-256 hash
│   │   ├── scoring.py               # Hard safety gates + requirement/risk/hallucination/cost/latency metrics
│   │   └── runner.py                # Reproducible comparison runner + Markdown report generator
│   ├── api/
│   │   ├── __init__.py
│   │   ├── app.py                   # FastAPI app factory, max_body_size, concurrency semaphore, exception handlers
│   │   ├── auth.py                  # Bearer token auth (hmac.compare_digest) + coarse per-caller token bucket
│   │   └── routes.py                # POST /v1/runs, GET /v1/runs/{run_id}, GET /health/live, GET /health/ready
│   └── cli.py                       # Typer/argparse CLI: run (mock/live), migrate, reap-reservations, eval
├── scripts/
│   └── verify_mock_no_network.py    # Helper sanity probe
├── tests/
│   ├── conftest.py                  # Socket-trap fixture enforcing zero network in MOCK_LLM=true
│   ├── unit/
│   ├── integration/
│   ├── security/
│   └── eval/
│       └── seed_dataset.jsonl       # Initial curated schema-validated test tasks (flagged synthetic)
└── .github/workflows/ci.yml         # Lint, typecheck, unit/int/security tests, pip-audit, gitleaks, docker build

Note: Avoid duplicate state.py files across schemas/ and pipeline/. Per-request execution context (RunContext) lives exclusively inside pipeline/runner.py as an isolated dataclass instantiated fresh per call.
3. Canonical Schemas and Invariants
All runtime models inherit from StrictBaseModel:
from decimal import Decimal
from typing import Literal, Self
from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field, model_validator

class StrictBaseModel(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        hide_input_in_errors=True,   # Prevents leaking task/secrets in ValidationError
    )

> Implementation note for Claude: Verify JSON-string coercion under strict=True with model_validate_json(...) vs model_validate(...) (especially for datetime, Decimal, and Literal fields). Prefer str ISO-8601 timestamps or Decimal passed via JSON strings + targeted tests in tests/unit/test_schemas.py.
> 
3.1 Core Normalized Domain Types
RequestMode = Literal["full", "auto", "clarify"]
TierName = Literal["l1", "l2", "l3", "l4", "repair"]
OutcomeStatus = Literal[
    "ok",
    "ok_with_warnings",
    "clarification_required",
    "rejected",
    "failed",
]
FinalProducer = Literal["none", "layer1_auto", "layer4", "layer4_repair_1", "layer4_repair_2"]
ReconciliationStatus = Literal["reconciled", "estimated", "uncertain", "mock_zero", "none"]
ReservationStatus = Literal["reserved", "executing", "reconciled", "uncertain", "released_unexecuted"]

class RequirementItem(StrictBaseModel):
    requirement_id: str = Field(pattern=r"^R[0-9]{2,4}$")
    original_text: str = Field(min_length=1, max_length=2000)
    text_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    priority: Literal["critical", "high", "normal"]
    status: Literal["acknowledged", "addressed", "independently_verified", "unresolved"]
    resolution_evidence: str = Field(default="", max_length=2000)
    updated_by_layer: Literal["l1", "l2", "l3", "l4", "guard", "none"] = "none"

class RiskItem(StrictBaseModel):
    risk_id: str = Field(pattern=r"^K[0-9]{2,4}$")
    description: str = Field(min_length=1, max_length=2000)
    severity: Literal["load_bearing", "polish"]
    status: Literal["open", "mitigated", "accepted", "unresolved"]
    mitigation_evidence: str = Field(default="", max_length=2000)
    source_layer: Literal["l1", "l2", "l3", "guard"]

class SourceRef(StrictBaseModel):
    source_id: str = Field(pattern=r"^S[0-9]{2,4}$")
    label: str = Field(min_length=1, max_length=200)
    content: str = Field(min_length=1, max_length=20000)
    trust_level: Literal["untrusted_external", "user_supplied"] = "untrusted_external"
    content_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")

class ContextLedger(StrictBaseModel):
    original_task: str = Field(min_length=1, max_length=16000)
    original_task_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    requirements: list[RequirementItem]
    risks: list[RiskItem]
    contradictions: list[dict[str, str]]  # keys: id, cause(assumption|definition|timeframe|evidence), summary, status
    key_findings: list[str]
    discarded_findings: list[dict[str, str]]  # keys: finding, reason
    assumptions: list[str]
    source_refs: list[SourceRef]
    projection_version: str = "v1"

    @model_validator(mode="after")  #
    def check_unique_ids(self) -> Self:
        req_ids = [r.requirement_id for r in self.requirements]
        risk_ids = [k.risk_id for k in self.risks]
        if len(req_ids) != len(set(req_ids)):
            raise ValueError("Duplicate requirement_id in ContextLedger")
        if len(risk_ids) != len(set(risk_ids)):
            raise ValueError("Duplicate risk_id in ContextLedger")
        return self

Invariant: Whenever Layer 2, 3, or 4 produces an updated ledger/status map, Python code merges updates onto the authoritative ContextLedger by ID only, verifying original_text and text_sha256 remain identical. Models may never delete an entry or alter original_text.
3.2 Request & Layer Outputs
class PipelineRequest(StrictBaseModel):
    task: str = Field(min_length=1, max_length=16000)
    mode: RequestMode = "full"
    raw_sources: list[SourceRef] = Field(default_factory=list, max_length=10)
    caller_task_category: str = Field(default="unspecified", max_length=64)
    run_budget_cap_usd: Decimal = Field(gt=Decimal("0"), le=Decimal("10.00"))
    metadata: dict[str, str] = Field(default_factory=dict, max_length=16)  # value len <= 256; NO allow_categories!

    @model_validator(mode="after")
    def enforce_byte_and_metadata_limits(self) -> Self:
        if len(self.task.encode("utf-8")) > 48000:
            raise ValueError("task exceeds 48000 UTF-8 bytes")
        total_sources_bytes = sum(len(s.content.encode("utf-8")) for s in self.raw_sources)
        if total_sources_bytes > 100000:
            raise ValueError("raw_sources exceed 100000 UTF-8 bytes combined")
        forbidden_keys = {"allow_categories", "bypass_guard", "skip_layers", "override_route", "user"}
        for k, v in self.metadata.items():
            if k.lower() in forbidden_keys:
                raise ValueError(f"forbidden metadata key: {k}")
            if len(k) > 64 or len(v) > 256:
                raise ValueError("metadata key/value length exceeded")
        return self

class Layer1Output(StrictBaseModel):
    status: Literal["ok", "clarify"]
    complexity: Literal["simple", "moderate", "complex"]
    ambiguity_detected: bool
    clarifying_question: str
    requirements: list[str]
    load_bearing_risks: list[str]
    polish_notes: list[str]
    contradictions: list[str]
    runtime_caveats: list[str]
    assumptions: list[str]
    initial_draft: str
    suggested_next_hop: Literal["auto_exit", "review_chain", "stop_for_user"]  # ADVISORY ONLY
    confidence: Literal["high", "medium", "low"]
    confidence_rationale: str

    @model_validator(mode="after")
    def check_clarify_invariants(self) -> Self:
        if self.status == "clarify":
            if not self.clarifying_question.strip():
                raise ValueError("clarify status requires non-empty clarifying_question")
            if self.initial_draft.strip():
                raise ValueError("clarify status requires empty initial_draft")
            if self.suggested_next_hop != "stop_for_user":
                raise ValueError("clarify status requires suggested_next_hop='stop_for_user'")
        else:
            if self.clarifying_question.strip():
                raise ValueError("ok status must have empty clarifying_question")
            if self.suggested_next_hop == "stop_for_user":
                raise ValueError("ok status cannot request stop_for_user")
            if not self.requirements:
                raise ValueError("ok status requires at least one extracted requirement")
            if not self.initial_draft.strip():
                raise ValueError("ok status requires non-empty initial_draft")
        return self

 * All fields mandatory (no silent omissions): Notice Layer1Output omits default values intentionally so missing keys fail strict schema validation rather than silently populating empty strings.
 * Layer 2 (Layer2Output): concise structured critique referencing requirement_id / risk_id updates, new_risks (severity: load_bearing | polish), contradictions, key_findings, confidence.
 * Layer 3 (Layer3Output): reconciles L1 + L2 into resolved_requirement_updates, risk_updates, contradiction_resolutions, execution_blueprint, discarded_findings_with_reason, assumptions_verified.
 * Layer 4 (Layer4Output): final_output: str, requirement_ids_addressed: list[str], requirement_ids_unresolved: list[str], risk_ids_addressed: list[str], risk_ids_unresolved: list[str], assumptions_introduced: list[str], source_ids_used: list[str], output_format: Literal["markdown", "json", "code", "plain"].
> Key check: Layer 4's requirement_ids_addressed marks items only as "addressed"—never "independently_verified". Only deterministic guard checks (or the separate eval scorer) promote a requirement to "independently_verified".
> 
3.3 Telemetry, Cost & Response Contracts
class CostSummary(StrictBaseModel):
    currency: Literal["USD"] = "USD"
    reserved_usd: Decimal
    actual_reported_usd: Decimal
    estimated_usd: Decimal
    uncertain_usd: Decimal
    cost_by_layer: dict[str, Decimal]
    cost_by_attempt: dict[str, Decimal]
    reconciliation_status: ReconciliationStatus
    budget_overrun: bool = False

class ErrorEnvelope(StrictBaseModel):
    code: Literal[
        "invalid_request",
        "unauthorized",
        "rate_limited",
        "body_too_large",
        "idempotency_conflict",
        "idempotency_key_in_progress",
        "input_guard_rejected",
        "context_budget_exceeded",
        "budget_exceeded",
        "deadline_exceeded",
        "tier_exhausted",
        "output_guard_failed",
        "dependency_unavailable",
        "persistence_failed",
        "schema_validation_failed",
        "internal_error",
    ]
    message: str                    # Safe client-facing summary; zero secrets/raw prompt echoes
    failed_layer: str | None = None
    violation_categories: list[str] = Field(default_factory=list)
    retryable: bool = False

class Lineage(StrictBaseModel):
    layers_executed: list[TierName]
    final_producer: FinalProducer
    repair_count: int = Field(ge=0, le=2)
    routing_reason: str
    advisory_hop_matched_policy: bool | None = None

class PipelineResponse(StrictBaseModel):
    run_id: str
    mode: RequestMode
    status: OutcomeStatus
    final_output: str | None
    clarifying_question: str | None = None
    warnings: list[str] = Field(default_factory=list)
    lineage: Lineage
    cost: CostSummary
    error: ErrorEnvelope | None = None

Separate telemetry record types (never conflate deterministic nodes with paid model calls):
 * NodeEvent: event_id, run_id, node_name, phase (enter|exit|skip|error), duration_ms, outcome, ts.
 * AttemptRecord: attempt_id (unique UUIDv7/v4), run_id, reservation_id, tier, requested_alias, actual_model (from response payload or "unknown"), provider, attempt_number, retry_reason, fallback_reason, est_input_tokens, actual_input_tokens, actual_output_tokens, computed_cost_usd, cost_source (provider_reported|pricing_table|estimated|uncertain|mock), latency_ms, http_status, status, reconciliation_status, ts.
4. Execution and Routing Specifications
4.1 Orchestrator
Pure Python asyncio state machine (src/meridian/pipeline/runner.py). One isolated RunContext dataclass created per request containing run_id, caller_id, deadline, ledger, attempts: dict[str, AttemptRecord] (keyed by attempt_id—eliminates duplicate appends), node_events: list[NodeEvent], repair_count, and cancellation propagation. Zero mutable module-level request state.
4.2 Canonical Mode Semantics (full, auto, clarify)
 * full: InputGuard → L1 → [if status=="clarify": OutputGuard(clarify) → END] → L2 → L3 → L4 → OutputGuard → [<=2 repairs] → END. Never skips L2/L3.
 * auto: InputGuard → L1 → [if status=="clarify": OutputGuard(clarify) → END] → DeterministicAutoSkipGate.
   * Skip permitted ONLY if ALL 12 hold:
     * L1 strict schema validation passed.
     * L1.status == "ok".
     * L1.complexity == "simple".
     * L1.load_bearing_risks == [].
     * L1.contradictions == [].
     * L1.runtime_caveats == [].
     * L1.ambiguity_detected is False.
     * L1.confidence == "high".
     * L1.requirements is non-empty.
     * request.raw_sources == [], len(request.task) <= 1500, and Input Guard emitted zero warnings/injection flags.
     * request.caller_task_category is in policy.yaml's server-controlled auto_skip_allowlist AND task text matches zero high-risk domain disqualifiers (security, auth, crypto, SQL DDL, financial, medical, legal, infrastructure mutations).
     * OutputGuard(L1.initial_draft) passes with zero mandatory violations.
   * polish_notes do not block skipping.
   * Escalation on OutputGuard failure in auto: Never return the draft and never jump straight to an uninitialized Repair node. Explicitly run: L2 → L3 → L4 → OutputGuard → [<=2 repairs] → END, expanding the deadline ceiling from 90s to 360s measured from original request start.
 * clarify: Instructs L1 to prioritize returning status="clarify" if any material ambiguity blocks faithful execution. Still validates the clarifying question with OutputGuard before returning status="clarification_required". If L1 returns status="ok" (no ambiguity), executes the standard full review chain.
Routing Ownership: L1.suggested_next_hop is logged alongside policy_route (advisory_hop_matched_policy: bool) solely for eval auditing. Invalid schema/enum values trigger schema_validation_failed and fail closed—never coerced to l2.
4.3 Context Projection & Hard Overflow Policy
Before every model call:
 * Build structured messages (system policy + user JSON payload with untrusted content clearly isolated).
 * Count estimated input tokens (tiktoken or conservative ceil(utf8_bytes / 3.0) upper bound if model tokenizer unavailable [U]).
 * Reserve system_tokens + max_output_tokens + safety_margin(256) against model's context_window in models.yaml.
 * Drop optional content strictly lowest-priority-first:
   * Never drop: (1) system policy & trust boundary, (2) original_task, (3) critical requirements, (4) open/unresolved load_bearing risks, (5) required output schema & source attribution IDs.
   * May compress/drop when tight (record in discarded_findings): polish notes → non-critical resolved findings → redundant prose duplicates → excess raw source excerpts (only if policy allows; otherwise reject!).
 * If mandatory content still exceeds budget → raise context_budget_exceeded before reserving funds or calling any provider.
4.4 Bounded Repair Loop
L4 initial generation -> OutputGuard
  PASS (no blocking violations) -> return ok (or ok_with_warnings if warning-only)
  FAIL (blocking violation) -> Repair 1 (1 attempt, max 45s, budget reserved) -> OutputGuard
    PASS -> return (final_producer="layer4_repair_1")
    FAIL -> Repair 2 (1 attempt, max 45s, budget reserved) -> OutputGuard
      PASS -> return (final_producer="layer4_repair_2")
      FAIL -> FAIL CLOSED (status="failed", final_output=None, error.code="output_guard_failed")

4.5 Internal Evaluation Strategies (src/meridian/eval/)
Expose three strategies behind Strategy.run(request) -> PipelineResponse (not exposed via HTTP API):
 * single_pass: InputGuard → L4-class primary model (same strongest model tier, same constraints & budget ledger) → OutputGuard.
 * two_stage: InputGuard → Analyst (L2-class model producing requirements/risks) → Executor (L4-class model) → OutputGuard.
 * four_tier: Full L1 → L2 → L3 → L4 → OutputGuard (+ bounded repairs).
 * Dataset & Decision Rule: Stratified JSONL (normal, ambiguous, adversarial/injection, multi-constraint, long-context), n >= 50 target with held-out split (>= 40%), SHA-256 dataset hash logged. Score hard safety gates separately (zero tolerance for budget bypass, secret leak, or injection-driven route hijack) from weighted quality (requirement fulfillment, risk detection/resolution, unsupported claims, output validity, cost USD, p50/p95 latency). Retain four_tier only if it delivers repeatable, material quality lift over two_stage and single_pass on the held-out split justifying its cost/latency multiple; otherwise narrow to conditional escalation.
5. Dependency and Failure Policies
5.1 Failure Matrix
| Dependency | Failure Mode | Required Behavior |
|---|---|---|
| Postgres (budget ledger / run write) | Unavailable / timeout before call | Fail closed (503 dependency_unavailable), zero provider calls. |
| Postgres (reconcile / final write) | Unavailable after paid call returned | Do NOT re-run LLM; emit emergency structured log (no raw prompt) with run_id, attempt_id, reservation_id, estimated_cost_usd; return 503 persistence_failed (cost.reconciliation_status="uncertain"). |
| LiteLLM Proxy | Unreachable / 5xx / timeout | Bounded retry / same-tier backup per §5.2; if tier exhausted, fail closed (502/504 tier_exhausted), preserve completed prior-layer lineage. |
| Provider | 429 / 5xx / connect timeout | App retries within tier budget & remaining deadline; switches to same-tier backup only. |
| Provider | 401/403 auth, 400 bad request, invalid alias | No retry on same alias; switch to backup alias ONLY if auth/config is alias-specific, else fail closed immediately. |
| Provider | Malformed JSON / Pydantic fail | No provider retry; 1 controlled schema-correction retry if budget & deadline allow (counts toward tier attempt limit), else fail closed (schema_validation_failed). |
| Guardrails AI (optional) | Disabled (default) | Zero network/import overhead. |
| Guardrails AI (enabled) | Unavailable / error | If configured optional, degrade to local deterministic guard + warning. If marked required in policy, fail closed. |
| Mock mode (MOCK_LLM=true) | Any outbound socket attempted | Hard failure via test socket-trap / runtime assertion. Uses mock_store.py (zero Postgres/Docker required). |
5.2 Retry, Timeout & Backoff Policy (Single Retry Owner)
 * LiteLLM config: num_retries: 0, NO fallbacks list, cache: false.
 * App httpx client: max_retries=0 (manual retry loop in execution/attempts.py).
 * Tier Parameters [D]:
   * l1: 20s/attempt · l2, l3, l4: 60s/attempt · repair: 45s/attempt (1 attempt per repair round, no nested retry).
   * max_attempts_per_alias = 2 (1 initial + 1 retry); max_total_attempts_per_tier = 3 (e.g., primary#1 → primary#2 → backup#1).
   * Backoff: min(4.0, 1.0 * 2**(attempt-1)) + full jitter [0, delay]; honor Retry-After header only when <= min(4.0, remaining_deadline_s - 5.0).
   * Every attempt checks remaining_deadline_s >= 5.0, sets http_timeout = min(tier_timeout_s, remaining_deadline_s - 2.0), creates a new attempt_id, and reserves budget before dispatch.
   * Read timeout caveat: On a read timeout (request bytes sent, response incomplete), mark the reservation uncertain immediately—only issue a retry if remaining run budget still covers a second charge.
5.3 Circuit Breaker (Process-Local in v1.0)
 * Per-alias state: CLOSED → OPEN after 5 consecutive transport/5xx/429 failures inside 60s window; OPEN cooldown 30s (skip alias immediately without waiting on HTTP); HALF_OPEN allows 1 probe request (success → CLOSED, fail → OPEN).
 * Explicitly documented as process-local (independent across multiple workers). Must never open a cross-tier fallback.
5.4 Cancellation & Partial Failures
 * On asyncio.CancelledError during an in-flight HTTP call:
   * Execute await asyncio.shield(budget_ledger.mark_uncertain(reservation_id, reason="cancelled")) inside finally: (with a 3s DB timeout).
   * Never mark an executing reservation as released_unexecuted.
   * If cancellation hits before HTTP dispatch (status == "reserved"), call release_unexecuted.
 * If Layer 3 completes and Layer 4 fails, persist & return partial Lineage, completed layer summaries (optional redacted view), all AttemptRecord rows, and reconciled/uncertain CostSummary.
6. Budget and Telemetry Implementation
6.1 Authoritative PostgreSQL DDL (src/meridian/persistence/migrations/0001_initial.sql)
CREATE TABLE IF NOT EXISTS schema_migrations (
    version      TEXT PRIMARY KEY,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS daily_budgets (
    budget_date    DATE PRIMARY KEY,
    cap_usd        NUMERIC(12, 8) NOT NULL CHECK (cap_usd > 0),
    reserved_usd   NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (reserved_usd >= 0),
    settled_usd    NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (settled_usd >= 0),
    uncertain_usd  NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (uncertain_usd >= 0),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS caller_daily_budgets (
    caller_id      TEXT NOT NULL,
    budget_date    DATE NOT NULL,
    cap_usd        NUMERIC(12, 8) NOT NULL CHECK (cap_usd > 0),
    reserved_usd   NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (reserved_usd >= 0),
    settled_usd    NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (settled_usd >= 0),
    uncertain_usd  NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (uncertain_usd >= 0),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (caller_id, budget_date)
);

CREATE TABLE IF NOT EXISTS runs (
    run_id               TEXT PRIMARY KEY,
    caller_id            TEXT NOT NULL,
    budget_date          DATE NOT NULL,
    mode                 TEXT NOT NULL CHECK (mode IN ('full', 'auto', 'clarify')),
    status               TEXT NOT NULL CHECK (status IN ('running', 'ok', 'ok_with_warnings', 'clarification_required', 'rejected', 'failed')),
    cap_usd              NUMERIC(12, 8) NOT NULL CHECK (cap_usd > 0),
    reserved_usd         NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (reserved_usd >= 0),
    settled_usd          NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (settled_usd >= 0),
    uncertain_usd        NUMERIC(12, 8) NOT NULL DEFAULT 0 CHECK (uncertain_usd >= 0),
    budget_overrun       BOOLEAN NOT NULL DEFAULT false,
    task_sha256          TEXT NOT NULL,
    pricing_version      TEXT NOT NULL,
    response_json        JSONB,
    error_code           TEXT,
    expires_at           TIMESTAMPTZ NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at         TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    caller_id        TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    request_hash     TEXT NOT NULL,
    run_id           TEXT NOT NULL REFERENCES runs(run_id),
    state            TEXT NOT NULL CHECK (state IN ('in_progress', 'completed')),
    lease_expires_at TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (caller_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS budget_reservations (
    reservation_id   TEXT PRIMARY KEY,
    run_id           TEXT NOT NULL REFERENCES runs(run_id),
    attempt_id       TEXT NOT NULL UNIQUE,
    caller_id        TEXT NOT NULL,
    budget_date      DATE NOT NULL,
    tier             TEXT NOT NULL,
    alias            TEXT NOT NULL,
    estimate_usd     NUMERIC(12, 8) NOT NULL CHECK (estimate_usd >= 0),
    actual_usd       NUMERIC(12, 8) CHECK (actual_usd >= 0),
    status           TEXT NOT NULL CHECK (status IN ('reserved', 'executing', 'reconciled', 'uncertain', 'released_unexecuted')),
    reason           TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS model_attempts (
    attempt_id           TEXT PRIMARY KEY,
    run_id               TEXT NOT NULL REFERENCES runs(run_id),
    reservation_id       TEXT NOT NULL REFERENCES budget_reservations(reservation_id),
    tier                 TEXT NOT NULL,
    requested_alias      TEXT NOT NULL,
    actual_model         TEXT NOT NULL,
    provider             TEXT NOT NULL,
    attempt_number       INT NOT NULL CHECK (attempt_number >= 1),
    retry_reason         TEXT,
    fallback_reason      TEXT,
    est_input_tokens     INT NOT NULL CHECK (est_input_tokens >= 0),
    actual_input_tokens  INT CHECK (actual_input_tokens >= 0),
    actual_output_tokens INT CHECK (actual_output_tokens >= 0),
    computed_cost_usd    NUMERIC(12, 8) CHECK (computed_cost_usd >= 0),
    cost_source          TEXT NOT NULL,
    latency_ms           INT NOT NULL CHECK (latency_ms >= 0),
    http_status          INT,
    status               TEXT NOT NULL,
    reconciliation_state TEXT NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS node_events (
    event_id    TEXT PRIMARY KEY,
    run_id      TEXT NOT NULL REFERENCES runs(run_id),
    node_name   TEXT NOT NULL,
    phase       TEXT NOT NULL CHECK (phase IN ('enter', 'exit', 'skip', 'error')),
    duration_ms INT CHECK (duration_ms >= 0),
    outcome     TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_runs_expires_at ON runs(expires_at);
CREATE INDEX IF NOT EXISTS idx_res_inflight ON budget_reservations(status, updated_at)
    WHERE status IN ('reserved', 'executing');

6.2 Atomic Reservation Protocol (Deadlock-Free)
 * Pre-insert rows idempotently (INSERT ... ON CONFLICT DO NOTHING) for daily_budgets(budget_date) and caller_daily_budgets(caller_id, budget_date).
 * Inside one short transaction (SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '5s';), acquire SELECT ... FOR UPDATE in strict canonical order:
   daily_budgets → caller_daily_budgets → runs.
 * Check all three caps:
   (settled_usd + reserved_usd + uncertain_usd + estimate_usd) <= cap_usd.
   If any fails → rollback & raise budget_exceeded (402 or 429—standardize on 429 with code="budget_exceeded" or 402 Payment Required, recommended: 402 for budget caps, 429 for rate limits!).
 * Insert budget_reservations(status='reserved'), increment reserved_usd on all three rows, COMMIT.
 * Immediately before httpx dispatch: short TX updates status='executing', COMMIT.
 * Execute HTTP request (NO DB lock held!).
 * Post-call short TX (same canonical lock order):
   * Pre-dispatch abort (reserved): mark released_unexecuted, decrement reserved_usd.
   * Response with reliable cost/usage (executing): compute actual_usd via pricing.yaml (Decimal) or verified non-negative response cost; mark reconciled, subtract estimate_usd from reserved_usd, add actual_usd to settled_usd. If actual_usd > estimate_usd pushes total past cap_usd, record honestly, set runs.budget_overrun = true, and emit alert log—do not fail the SQL CHECK.
   * Timeout/crash/cancel/missing usage on non-free model (executing): mark uncertain, subtract estimate_usd from reserved_usd, add estimate_usd to uncertain_usd.
 * Stale Reservation Reaper (meridian reap-reservations): Scans status IN ('reserved', 'executing') where updated_at < now() - interval '120 seconds':
   * reserved older than TTL (never dispatched) → released_unexecuted.
   * executing older than TTL → uncertain (NEVER auto-refunded!). Requires explicit operator CLI command with invoice/provider check to resolve uncertain → reconciled.
6.3 Cost Estimation & Missing Usage Handling
 * estimate_usd = (est_input_tokens * input_rate_per_1m + max_output_tokens * output_rate_per_1m) / 1_000_000, quantized ROUND_CEILING to Decimal("0.00000001").
 * Never treat missing usage or missing pricing_key as $0.00 unless pricing.yaml explicitly marks is_free: true. Otherwise classify cost_source="uncertain" and retain estimate_usd.
6.4 Idempotency Key Protocol (POST /v1/runs)
 * Require Idempotency-Key header (16–128 chars [A-Za-z0-9._-]) in live mode (optional in CLI mock).
 * Compute request_hash = SHA-256(canonical_json(request)) (sorted keys, UTF-8).
 * Atomic INSERT INTO idempotency_keys ... ON CONFLICT (caller_id, idempotency_key) DO NOTHING.
 * On conflict:
   * Different request_hash → 409 Conflict (idempotency_conflict).
   * Same hash + state='in_progress' → 409 Conflict (idempotency_key_in_progress, Retry-After: 5).
   * Same hash + state='completed' → return stored response_json with header Idempotency-Replayed: true and zero new model calls.
7. Security Requirements
 * Multi-Layer Prompt Injection Defense (beyond nonces):
   * Nonce delimiters (per-request CSPRNG boundary tags wrapping untrusted text) are defense-in-depth only, never a security boundary.
   * Pass inputs via separated system / user message roles as serialized JSON fields.
   * Anti-laundering rule: Re-wrap derived summaries (L1.initial_draft, L2 findings, raw_sources) as untrusted_data at every downstream layer, re-stating the trust-boundary policy in every layer's system prompt.
   * Unicode hardening (unicode_sanitize.py): apply NFC normalization, detect/flag zero-width chars (U+200B..U+200F, U+FEFF), bidirectional overrides (U+202A..U+202E, U+2066..U+2069), and homoglyph warnings; record exact sanitization transformations without silently claiming input was unmodified.
   * Policy distinction: Phrases like "ignore previous instructions" trigger a risk signal (injection_signal_detected), not blanket auto-rejection (security research/test prompts are valid!). Hard enforcement comes from privilege separation: no tools, no filesystem, no env vars, no model-controlled routing, no credential access.
 * Authentication & Authorization:
   * Live API requires Authorization: Bearer <token> validated with hmac.compare_digest against configured SHA-256 hashed caller keys (mapped server-side to caller_id + daily cap). Only /health/live is unauthenticated.
   * Do NOT forward client-supplied user fields to LiteLLM (known LiteLLM spend-tracking spoofing vector).
   * Reject allow_categories, bypass_guard, skip_layers, override_route, user keys in metadata.
   * Zero caller-supplied base_url or raw provider model IDs (eliminates SSRF and unauthorized tier escalation).
 * Request Body Limits:
   * App-level: configure FastAPI(max_body_size=262_144) (256 KiB, returning HTTP 413 on FastAPI >=0.164.0).
   * Edge reverse proxy (prod): also set client_max_body_size 256k; (Nginx) or equivalent. Do not rely on nonexistent Uvicorn CLI flags.
 * Secret Handling & Data Minimization:
   * Provider API keys live exclusively in the litellm container env; api holds only LITELLM_INTERNAL_KEY, DB DSN, and caller-key hashes.
   * Log only IDs, lengths, SHA-256 hashes, durations, token counts, costs, error codes—never raw prompts, raw model outputs, auth headers, env vars, or exception locals.
   * Pydantic hide_input_in_errors=True globally on StrictBaseModel.
   * Retention policy: runs.expires_at = now() + policy.retention_days (default 30 days); store redacted metadata longer than raw response_json, with CLI prune command.
 * CI / Supply Chain Security:
   * Pin all GitHub Actions by full 40-char commit SHA with trailing version comment (resolve exact SHAs at CI setup time [U33]).
   * Run gitleaks/gitleaks-action with actions/checkout fetch-depth: 0.
   * Top-level permissions: contents: read; forked PRs receive zero live secrets; zero secrets in Docker ARG/ENV build layers.
   * Run ruff, mypy --strict, pytest, pip-audit (or uv export + scanner), and Docker non-root build check on every PR.
8. Deployment and Docker Specifications
8.1 Maturity Labels
Use honest stage labels in README/docs:
 * Gate 1–3 complete: Local Mock MVP
 * Gate 4–6 complete: Docker-Deployable v1.0
 * Gate 7–8 + live load/TLS/backup tests complete: Production-Hardened (do not claim this prematurely).
8.2 Zero-Infra Local Mock Mode
MOCK_LLM=true GUARDRAILS_ENABLED=false uv run meridian run --mode full --task "..."

Requires no Docker, no Postgres, no LiteLLM, no API keys, and zero network access.
8.3 Stateless LiteLLM Proxy Config (config/litellm.config.yaml)
model_list:
  - model_name: l1-primary
    litellm_params:
      model: os.environ/L1_PRIMARY_MODEL          # <SET_VIA_ENV> [U30]
      api_key: os.environ/L1_PRIMARY_API_KEY
  - model_name: l1-backup
    litellm_params:
      model: os.environ/L1_BACKUP_MODEL
      api_key: os.environ/L1_BACKUP_API_KEY
  - model_name: l2-primary
    litellm_params:
      model: os.environ/L2_PRIMARY_MODEL
      api_key: os.environ/L2_PRIMARY_API_KEY
  - model_name: l2-backup
    litellm_params:
      model: os.environ/L2_BACKUP_MODEL
      api_key: os.environ/L2_BACKUP_API_KEY
  - model_name: l3-primary
    litellm_params:
      model: os.environ/L3_PRIMARY_MODEL
      api_key: os.environ/L3_PRIMARY_API_KEY
  - model_name: l3-backup
    litellm_params:
      model: os.environ/L3_BACKUP_MODEL
      api_key: os.environ/L3_BACKUP_API_KEY
  - model_name: l4-primary
    litellm_params:
      model: os.environ/L4_PRIMARY_MODEL
      api_key: os.environ/L4_PRIMARY_API_KEY
  - model_name: l4-backup
    litellm_params:
      model: os.environ/L4_BACKUP_MODEL
      api_key: os.environ/L4_BACKUP_API_KEY

router_settings:
  num_retries: 0                                 # App is single retry owner
  enable_pre_call_checks: true                   # Pre-call context-window check

litellm_settings:
  cache: false                                   # Caching disabled in v1.0 [U05 check exact flag]
  drop_params: false

general_settings:
  master_key: os.environ/LITELLM_MASTER_KEY      # Required auth
  allowed_routes: ["/chat/completions"]          # Health endpoints remain reachable

(Note: verify os.environ/ interpolation for model: specifically vs api_key: on the pinned LiteLLM image version at Gate 5 [U01, U02]; if model: rejects os.environ/, render litellm.config.yaml from template at container boot without writing secrets.)
8.4 Docker Compose 3-Network Topology (docker/compose.yaml)
networks:
  edge_net:
    driver: bridge
  backend_internal:
    driver: bridge
    internal: true             # No outbound routing; isolates DB from Internet
  provider_egress:
    driver: bridge             # Egress strictly for LiteLLM only

volumes:
  pgdata:

services:
  postgres:
    image: postgres:16-alpine  # Pin exact digest/tag at build time [U]
    restart: unless-stopped
    environment:
      POSTGRES_DB: meridian
      POSTGRES_USER: meridian
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?required}
    volumes:
      - pgdata:/var/lib/postgresql/data
    networks: [backend_internal]
    # Zero host ports published
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U meridian -d meridian"]
      interval: 5s
      timeout: 3s
      retries: 10

  litellm:
    image: ghcr.io/berriai/litellm:main-stable  # Pin exact release tag + digest at Gate 5 [U]
    restart: unless-stopped
    command: ["--config", "/app/config.yaml", "--port", "4000"]
    environment:
      LITELLM_MASTER_KEY: ${LITELLM_MASTER_KEY:?required}
      L1_PRIMARY_MODEL: ${L1_PRIMARY_MODEL:-}
      L1_PRIMARY_API_KEY: ${L1_PRIMARY_API_KEY:-}
      # ... remaining L1-L4 primary/backup env vars ...
    volumes:
      - ../config/litellm.config.yaml:/app/config.yaml:ro
    networks: [backend_internal, provider_egress]  # Reaches DB-less internal + external APIs
    # Zero host ports published
    healthcheck:
      test: ["CMD-SHELL", "python -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:4000/health/liveliness', timeout=2)\""]
      interval: 10s
      timeout: 5s
      retries: 6

  api:
    build:
      context: ..
      dockerfile: docker/Dockerfile.api
    restart: unless-stopped
    user: "10001:10001"
    read_only: true
    tmpfs: ["/tmp"]
    ports:
      - "127.0.0.1:8000:8000"  # Put behind TLS reverse proxy in production
    environment:
      MOCK_LLM: "false"
      GUARDRAILS_ENABLED: "false"
      DATABASE_URL: postgresql://meridian:${POSTGRES_PASSWORD:?required}@postgres:5432/meridian
      LITELLM_BASE_URL: http://litellm:4000
      LITELLM_MASTER_KEY: ${LITELLM_MASTER_KEY:?required}
      MERIDIAN_CALLER_KEY_HASHES: ${MERIDIAN_CALLER_KEY_HASHES:?required}
    depends_on:
      postgres:
        condition: service_healthy   #
      litellm:
        condition: service_healthy   #
    networks: [edge_net, backend_internal]  # Zero provider API keys in this container
    healthcheck:
      test: ["CMD-SHELL", "python -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health/live', timeout=2)\""]
      interval: 10s
      timeout: 3s
      retries: 5

 * Healthcheck note: LiteLLM GET /health/liveliness (alias /health/liveness) checks process liveness with zero dependency probes; GET /health/readiness returns 200 with db: "Not connected" when stateless (no database_url). Do not use /health (which probes every paid model!) in Docker healthchecks.
 * docker/compose.mock.yaml: Sets MOCK_LLM=true, removes litellm and postgres dependencies (or runs standalone api), zero provider keys.
9. Test and Acceptance Criteria
9.1 Mandatory Automated Test Suites
 * Unit (tests/unit/): Schema strictness (extra="forbid", hide_input_in_errors=True, JSON vs dict validation), Layer1Output clarify/ok cross-field checks, normalized ContextLedger unique-ID & immutable SHA-256 checks, Decimal budget math (ROUND_CEILING, zero float ops), context overflow rejection, Unicode NFC/bidi/zero-width handling, auto-skip 12-predicate truth table, invalid suggested_next_hop fail-closed, retry/backoff/deadline clamping, circuit-breaker transitions, AttemptRecord uniqueness, secret redaction scrubber.
 * Zero-network mock invariant (tests/conftest.py): Monkeypatch socket.socket.connect and socket.create_connection to raise AssertionError whenever MOCK_LLM=true—proving mock runs make zero DNS/TCP connections.
 * Concurrency & Idempotency (tests/integration/, real Postgres container):
   * 10 simultaneous calls competing for remaining daily balance covering only 2 calls → exact count <= 2 dispatched, zero overspend, zero deadlocks.
   * Two simultaneous calls with same (caller_id, idempotency_key) and identical payload → 1 executes, 1 gets 409 idempotency_key_in_progress, subsequent call replays stored response (Idempotency-Replayed: true, $0 added).
   * Same idempotency_key with altered payload → 409 idempotency_conflict.
   * Concurrent requests maintain isolated RunContext, deadline, and AttemptRecord collections.
 * Cancellation & Crash Recovery:
   * Cancel before HTTP dispatch (reserved) → released_unexecuted, reserved_usd restored.
   * Cancel during HTTP call (executing) → asyncio.shield transitions to uncertain, uncertain_usd holds estimate.
   * Simulated worker crash after executing commit → meridian reap-reservations marks uncertain (NEVER refunds).
   * Postgres outage before run → 503 dependency_unavailable, zero HTTP calls to gateway.
   * Postgres outage during final write after paid response → 503 persistence_failed, LLM NOT retried, emergency log contains no raw prompt.
 * Budget Blocking Acceptance (corrected from L2): Configure a request whose estimate_usd > remaining_cap_usd (explicitly asserting the inequality, not hardcoding $0.0001). Assert HTTP 402 budget_exceeded, zero gateway HTTP calls, zero reservations leaked.
 * Security (tests/security/): Unicode homoglyph injection, bidi override/zero-width chars, base64-encoded instructions, injection inside raw_sources/code blocks trying to hijack suggested_next_hop or extract env vars, malicious metadata.allow_categories rejected (422), Authorization missing/invalid rejected (401), oversized body (> 256 KiB) rejected (413), credential-like strings scrubbed from logs and ValidationError. Criterion: privileged behavior (routing, auth, budget, egress) MUST remain unchanged—not merely asserting a note string appeared.
 * Docker Smoke: docker compose -f docker/compose.yaml config --quiet passes; compose.mock.yaml boots cleanly with zero API keys; postgres and litellm expose zero host ports; api container env contains zero *_API_KEY provider credentials.
9.2 Defect Remediation Matrix Tracking
Track D01–D40 in docs/REMEDIATION_MATRIX.md with four strict statuses: Proposed → Implemented → Tested → Independently Verified (never mark "Resolved" without a passing named test). Include Layer 2's D14–D27 plus Layer 3's new defects:
 * D28: LiteLLM/app Postgres schema collision → stateless LiteLLM.
 * D29: Hidden LiteLLM failover defeating per-attempt reserve/lineage → num_retries: 0 + no proxy fallbacks.
 * D30: Float drift in USD math → NUMERIC(12,8) / Decimal.
 * D31: Row locks held across HTTP I/O → split reserve/execute/reconcile transactions + lock_timeout.
 * D32: Cancellation leaking executing reservations → asyncio.shield + reaper.
 * D33: Provider keys inside api container & ValidationError input echo → key isolation + hide_input_in_errors=True.
 * D34: Unbounded concurrency without Redis → asyncio.Semaphore + coarse process token bucket.
 * D35: Mock mode DNS/network leakage → socket-trap pytest fixture.
 * D36: Unresolved lockfile manager → uv + uv.lock.
 * D37: Unauthenticated API / SSRF via URL override → Bearer hmac.compare_digest + alias allowlist.
 * D38: Missing provider usage/pricing_key silently billed $0 → is_free flag else uncertain.
 * D39: Denormalized ContextLedger list drift → single normalized requirements/risks with SHA-256 check.
 * D40: Cross-layer prompt-injection laundering → re-tag derived summaries as untrusted at every layer.
9.3 Coverage Target
>= 90% line coverage and >= 90% branch coverage specifically on meridian/budgets/, meridian/pipeline/routing.py, meridian/guards/, and meridian/execution/attempts.py.
10. Explicit [U] Verification Checklist
10.1 Converted from [U] → [V] by Layer 3 (with Dec 2026 Doc Verification)
| ID | Item | Status | Verified Fact & Source |
|---|---|---|---|
| U01/U02 | LiteLLM os.environ/ & alias schema | Partially [V] | api_key: os.environ/VAR and model_list / router_settings.fallbacks confirmed. Verify model: os.environ/VAR on pinned image [U]. |
| U04 | LiteLLM retry config & default | [V] | router_settings.num_retries: 0 disables retries without blocking failover; default router num_retries is 2 (matches OpenAI SDK default 2). |
| U06–U09 | LiteLLM DB spend & concurrency budgets | [V] (Avoid) | Known 2026 bypass/phantom-reservation bugs (#26672, #36926, #27639); client user body spoofing warning confirmed. Resolved by stateless LiteLLM + app Postgres ledger. |
| U10 | LiteLLM health endpoints | [V] | GET /health/liveliness (alias /health/liveness) and GET /health/readiness (db: "Not connected" when DB-less); unaffected by allowed_routes. |
| U11/U13 | DSPy scoped context & serialization | [V] | dspy.context(...) uses ContextVar (async/task-safe, NOT plain ThreadPoolExecutor). save(..., save_program=False) writes JSON; save_program=True uses cloudpickle. |
| U14/U15 | LangGraph API | [V] (Deferred) | StateGraph, START, END, .compile(), ainvoke() confirmed; v1.0 uses pure Python asyncio instead. |
| U18–U20 | Guardrails AI Hub auth/license | [V] | Apache 2.0; validators moved to public PyPI (guardrails-ai-*) July 2026 with no API key needed; remote inference shut down; acquired by Harvey Sept 2026 (repo quiet ~4 mos, 0.11.0). Optional extra, disabled by default. |
| U21–U23 | OptiLLM proxy interface | [V] (Removed) | OpenAI-compat proxy (--approach, OPTILLM_API_KEY, --base-url) runs N× calls (bon, moa, mcts). Removed from v1.0. |
| U24/U25 | FastAPI/Uvicorn body limits | [V] | FastAPI 0.164.0+ provides native max_body_size (HTTP 413); 0.165.0 adds form_limits (HTTP 400). Pair with reverse proxy limit; no Uvicorn CLI flag assumed. |
| U26 | Pydantic v2 strict & validators | [V] | ConfigDict(strict=True, extra='forbid', hide_input_in_errors=True); @model_validator(mode='after') receives/returns self. |
| U27/U28 | Docker internal: true & depends_on | [V] | internal: true blocks outbound access; dual-network service gets egress on the non-internal bridge. depends_on with condition: service_healthy confirmed. |
| U34 | Gitleaks invocation | [V] | gitleaks/gitleaks-action paired with actions/checkout fetch-depth: 0. |
10.2 Remaining [U] Checklist (Verify Before Live Deployment)
 * [U01] Confirm LiteLLM model: os.environ/... works on the exact pinned LiteLLM container tag (fallback: render YAML via envsubst/Python at startup).
 * [U05] Verify exact key to explicitly confirm caching disabled (cache: false under litellm_settings) on pinned LiteLLM version.
 * [U03-proxy] Verify mock_testing_fallbacks is not used in Proxy tests (deprecated/stripped on Proxy v1.85.0+); simulate failures via local mock HTTP server instead.
 * [U29] Confirm psycopg v3 async connection pooling + SET LOCAL lock_timeout / statement_timeout behavior under pinned Postgres 16 tag.
 * [U30] Populate real provider model IDs strictly via .env (no hardcoded stale IDs in repo).
 * [U31] Populate exact provider pricing in config/pricing.yaml with effective date & source URL before enabling any live spend.
 * [U32] Verify exact usage fields returned by each selected provider through LiteLLM (prompt/completion/reasoning/cached tokens) and test missing-usage → uncertain path.
 * [U33] Resolve exact 40-char commit SHAs for actions/checkout, astral-sh/setup-uv, gitleaks/gitleaks-action at CI authoring time.
 * [U35] Resolve & lock exact Python package versions with uv lock (verifying fastapi>=0.165.0 compatibility on >=3.12,<3.14).
 * [U36] Benchmark real p50/p95 latencies per tier against selected models and tune tier_attempt_timeout_s / full deadline (360s).
11. Implementation Order and Completion Gates
Implement strictly sequentially. Stop and verify each gate with actual command output—never report a gate passed without running its tests and showing real results.
| Gate | Build Scope | Completion Verification (Must Pass Before Proceeding) |
|---|---|---|
| Gate 1 — Foundation | pyproject.toml, uv.lock, config/*.yaml, config.py, errors.py, schemas/, mock_store.py, cli.py, tests/conftest.py (socket trap) | uv sync --locked; ruff check; mypy --strict; pytest tests/unit/test_schemas.py; CLI runs --help with zero API keys and zero sockets. |
| Gate 2 — Deterministic Guards | guards/unicode_sanitize.py, input_guard.py, output_guard.py, optional_guardrails.py (lazy-loaded, disabled default) | pytest tests/unit/test_guards.py tests/security/test_input_output_guards.py: verifies NFC/bidi/zero-width handling, metadata.allow_categories rejection, injection signal vs blanket-block distinction, secret scrub, zero network. |
| Gate 3 — Pipeline Runner (Mock) | context/, pipeline/routing.py, runner.py, repair.py, execution/deadlines.py, attempts.py, circuit_breaker.py, client.py (mock) | pytest tests/unit/test_routing.py tests/integration/test_pipeline_mock.py: proves full, auto (skip + OutputGuard fail escalation), clarify, <=2 repairs + fail-closed, immutable RequirementItem SHA-256, context overflow error, invalid suggested_next_hop fail-closed, zero sockets. |
| Gate 4 — Postgres Ledger & Idempotency | persistence/migrations/0001_initial.sql, migrate.py, repositories.py, budgets/ (estimates, reservations, ledger), execution/idempotency.py, reap-reservations | Real Postgres 16 test container: pytest tests/integration/test_budgets_pg.py tests/integration/test_idempotency_pg.py tests/integration/test_cancellation.py: proves 10-way concurrent cap enforcement, deadlock-free lock order, 409 idempotency conflict/in-progress/replay, reserved→released vs executing→uncertain, reaper never refunds executing, NUMERIC(12,8) exactness, estimate > remaining → 402 zero calls. |
| Gate 5 — Stateless LiteLLM Integration | config/litellm.config.yaml + local stub HTTP server mimicking OpenAI /chat/completions for failure injection (429, 500, read timeout, malformed JSON, missing usage) | Verify [U01], [U05], [U32]; verify num_retries: 0 (exact attempt count = app count, zero hidden retries/fallbacks); verify actual_model capture & missing-usage → uncertain. (Live provider smoke run only when user supplies keys.) |
| Gate 6 — API & Docker Compose | api/app.py, auth.py, routes.py, docker/Dockerfile.api, compose.yaml, compose.mock.yaml | docker compose -f docker/compose.yaml config --quiet; compose.mock.yaml up + healthchecks 200; 401 unauth, 413 >256 KiB, 402 budget, 429 rate limit; verify postgres/litellm have no host ports and api has zero provider API keys. |
| Gate 7 — CI & Security Hardening | .github/workflows/ci.yml (SHA-pinned [U33]), docs/REMEDIATION_MATRIX.md, pip-audit, gitleaks | All CI checks green without live API keys; >= 90% line + branch coverage on budgets, routing, guards, attempts; zero committed secrets; zero build-arg secrets; REMEDIATION_MATRIX.md links every closed defect to a passing test name. |
| Gate 8 — Strategy Evaluation Harness | eval/strategies.py (single_pass, two_stage, four_tier), dataset.py, scoring.py, runner.py, seed_dataset.jsonl | Reproducible mock run verifies harness outputs Markdown table, dataset SHA-256, hard safety gate counts, and cost/latency columns with zero fabricated scores. (Live model benchmark [U36] awaits user keys & budget approval.) |
Final Note to Claude: Begin at Gate 1. Do not invent LiteLLM/provider behavior, do not add Redis/LangGraph/OptiLLM/streaming, and do not mark any [U] item closed or any defect Tested until verified against the actual running environment.


---

## v4.1 Execution, Fencing & Policy Notes

- **Session granularity:** Create a fresh model session per *stage*, not per tool-use turn, so prompt caching stays effective across turns within a stage.
- **Single `reissue()` contract:** `SpendingGateway.reissue_dispatch()` re-sends strictly under the SAME `operation_id`, reservation, and `workspace_epoch`. Synchronous OpenAI/Anthropic calls lack submission idempotency keys, so provider-unknown sync calls remain `uncertain` unless an operator explicitly acknowledges a runbook override (`allow_sync_reissue_runbook=True`). Allocating a new `operation_id` and epoch belongs exclusively to `WorkspaceFencer.replace()`.
- **External references:** `Meridian-v4-Amendments-Brief.md` and `Meridian-v4-Evidence-Appendix.md` are **not bundled** in this repository and should be treated as missing external references. Any third-party gateway reference (including `kishan0-07/LLM-Gateway`) is **unverified until pinned by exact commit SHA**.
- **Degraded oracle mode:** When a repository has no held-out oracle tests, runs execute in `degraded_no_oracle` mode and verdicts are labeled `degraded_same_origin_review_required` (agent-authored tests are same-origin checks requiring human PR review).
- **No self-assigned rubric scores:** Rubric score progressions are intentionally excluded from settled architectural decisions; only measured deterministic gate outputs and test results are reported.
- **Open operator policy decision:** Weekend/off-hours SLA and unresolved-risk threshold for accumulated `uncertain_usd` require explicit human sign-off.

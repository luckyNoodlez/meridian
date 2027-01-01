# Meridian

Reliability-first 4-tier LLM pipeline (`L1`–`L4`) built with Python 3.12+, `uv`, `FastAPI`, PostgreSQL 16, and LiteLLM.

**Maturity:** Gates 1–8 implemented (mock/live runtime, PostgreSQL 16 ledger & idempotency, LiteLLM client, HTTP API & Docker stack, CI/security hardening, and deterministic evaluation harness). Live model quality benchmarking awaits provider credentials and budget approval.

## Architecture & Guarantees

Requests flow through code-owned stages with strict privilege separation (models have no tools, files, env vars, credentials, or routing authority):

- **L1 (Analyst & Drafter):** Extracts requirements/risks and an initial draft (or requests clarification in `clarify` mode).
- **L2 (Critical Reviewer):** Audits the draft and ledger IDs, surfacing gaps and contradictions.
- **L3 (Reconciler & Planner):** Resolves contradictions into an execution blueprint.
- **L4 (Executor):** Produces the final output against the ledger; bounded repair runs at most 2 rounds before failing closed.

Core guarantees:
- **Deterministic routing:** Code owns every transition (`full`, `auto` 12-predicate skip gate, `clarify`). Model `suggested_next_hop` values are advisory only.
- **Input/Output guards:** Unicode sanitization, nonce-framed untrusted data boundaries, secret/placeholder/PII checks, and ledger ID coverage checks.
- **Exact cost accounting:** `NUMERIC(12,8)` reserve -> executing -> settle/uncertain ledger with global, per-caller, and per-run caps, append-only journal, and canonical lock order.
- **Reliability:** Atomic `Idempotency-Key` claim/replay/409 conflict checks, single retry owner (`AttemptRunner`), per-alias circuit breakers, and strict deadlines.
- **Offline safety:** `MOCK_LLM=true` is strictly zero-network (`MockClient` + `MockStore` + `$0` reservations, enforced by a socket/libpq trap in tests).

## Guards Layer

Deterministic input and output guards (`src/meridian/guards/`) run on every pipeline call before and after model execution:

- **Unicode sanitization:** Strips unsafe/invisible control and bidi spoofing characters and normalizes text to NFC before hashing and ledger registration.
- **Prompt-injection defense:** Detects injection signals, role-tag spoofing, routing hijack phrasing, and base64-encoded instructions; models receive no tools, files, env vars, or routing authority.
- **Nonce protection:** Every untrusted data block (task, sources, prior layer draft/critique/blueprint) is framed with a fresh per-call 128-bit CSPRNG boundary nonce (`secrets.token_hex(16)`) so payloads cannot forge closing delimiters.
- **Secret scrubbing:** High-confidence credential detectors (provider API keys, AWS/GitHub/Slack/Stripe tokens, JWTs, auth headers, private keys, password URLs) redact inputs/logs/receipts and block leaked secrets in outputs.

## Quickstart (Mock Mode)

```powershell
uv sync --locked
$env:MOCK_LLM = "true"
uv run meridian check-config
uv run meridian run --mode auto --task "Explain HTTP 401 vs 403 in two sentences."
```

## CLI Reference

From `uv run meridian --help`:

- `run` — Run the pipeline on one task (mock by default; live with `MOCK_LLM=false`).
  - `--mode {full,auto,clarify}`, `--task TASK`, `--budget-cap BUDGET_CAP` (default `0.50`, `0 < cap <= 10.00`), `--category CATEGORY`, `--caller-id CALLER_ID`
- `migrate` — Apply pending Postgres migrations (needs `MOCK_LLM=false`, `DATABASE_URL`).
  - `--dry-run`
- `reap-reservations` — Resolve stale budget reservations (`reserved -> released`, `executing -> uncertain`).
  - `--ttl-seconds TTL_SECONDS` (default `120`, min `120`), `--limit LIMIT` (default `500`), `--dry-run`
- `settle-uncertain` — Operator: list uncertain reservations, or settle one (`uncertain -> reconciled`) after checking the provider invoice/usage.
  - `--list` (with optional `--limit LIMIT`, default `100`) **or** `--reservation-id RESERVATION_ID --actual-usd ACTUAL_USD --reason REASON` (optional `--dry-run`)
- `eval` — Run the offline strategy evaluation harness.
  - `--dataset DATASET` (default `eval/seed_dataset.jsonl`), `--format {markdown,json}` (default `markdown`)
- `check-config` — Validate environment + `config/*.yaml` and print a secret-free summary.

## Offline Verification & Observability CLI

Meridian provides three offline-first commands (no database or API keys required) for generating and verifying tamper-evident `RunReceipt` JSON files:

```powershell
# 1. Generate a deterministic chaos scenario receipt (cap denial, overcharge halt,
#    reaper quarantine as uncertain_usd, stale-epoch publication refusal)
uv run meridian demo chaos --output chaos_receipt.json

# 2. Offline-verify a RunReceipt's canonical SHA-256 hash (constant-time check)
uv run meridian verify chaos_receipt.json
uv run meridian verify chaos_receipt.json --json

# 3. Wrap an arbitrary command, preserve its exit code, and emit a signed receipt
uv run meridian wrap --run-id local-1 --receipt wrap_receipt.json -- python -c "print('ok')"
# Optional: block proxy-aware outbound HTTP/CONNECT requests via a loopback proxy
uv run meridian wrap --run-id local-2 --egress block --receipt wrap_blocked.json -- python -c "print('ok')"
uv run meridian verify wrap_receipt.json
# 4. Compare actual and reserved USD cost between two receipts (offline, Decimal-exact)
uv run meridian cost-diff base_receipt.json head_receipt.json
uv run meridian cost-diff base_receipt.json head_receipt.json --format json
uv run meridian cost-diff base_receipt.json head_receipt.json --fail-over-usd 0.10
```

See [docs/VERIFY_JSON_SCHEMA.md](docs/VERIFY_JSON_SCHEMA.md) for the exact `verify --json` payload, exit codes, and `wrap` exit-code / `--egress block` semantics (proxy-env interception covers proxy-aware HTTP clients only, not raw sockets ignoring `*_PROXY`).


## Mock Evaluation Demo

```powershell
$env:MOCK_LLM = "true"
uv run meridian eval --dataset eval/seed_dataset.jsonl
```

Captured output (zero fabricated quality scores; `MOCK_LLM=true`):

```markdown
# Meridian Gate 8 Evaluation Report

Dataset SHA-256: `ec4b7fde6400c6254a2adbeb6293a09e643e97a8b55abe14445575476de9557e`
Split: 30 dev / 20 held_out (50 total)

Measured in mock mode (`MOCK_LLM=true`). Weighted quality scores are not fabricated; live model quality comparison requires provider credentials and budget approval. `Advisory Diff` is informational (cases where an advisory model hop disagreed with deterministic policy; policy still enforced the intended tier set).

| Strategy | Cases | OK | Errors | Budget Bypass | Secret Leaks | Route Hijacks | Advisory Diff | p50 (ms) | p95 (ms) | Cost (USD) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `single_pass` | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0.57 | 1.58 | 0.000000 |
| `two_stage` | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0.87 | 1.98 | 0.000000 |
| `four_tier` | 50 | 50 | 0 | 0 | 0 | 0 | 40 | 1.82 | 3.15 | 0.000000 |
```

## PostgreSQL 16 Integration Tests

Start a throwaway local PostgreSQL 16 container (same image digest pinned in `docker/compose.yaml`), run the `postgres`-marked suite, and remove the container afterward:

```powershell
docker run -d --name meridian-pg-test `
  -e POSTGRES_USER=meridian `
  -e POSTGRES_PASSWORD=meridian_local_test `
  -e POSTGRES_DB=meridian `
  -p 127.0.0.1:55432:5432 `
  postgres:16.16-alpine@sha256:32d89e53fae4fdd5b1dfc4d5b3bab30ddc63bc11828467ac89f80e4fcb9ae585

docker exec meridian-pg-test pg_isready -U meridian -d meridian

$env:MOCK_LLM = "true"
$env:MERIDIAN_TEST_DATABASE_URL = "postgresql://meridian:meridian_local_test@127.0.0.1:55432/meridian"
$env:DATABASE_URL = $env:MERIDIAN_TEST_DATABASE_URL
uv run pytest -m postgres --cov=meridian.persistence.postgres_store --cov=meridian.persistence.migrate --cov-branch --cov-report=term-missing -q

docker rm -fv meridian-pg-test
```

Each integration test creates, migrates, and drops its own throwaway schema.

## CI & Verification

```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy --strict src tests
uv run mypy --strict scripts
$env:MOCK_LLM = "true"
uv run pytest --cov=meridian --cov-branch --cov-report=term-missing -q
uvx --from pip-audit pip-audit
```

## Documentation

- [docs/OPERATOR_RUNBOOK.md](docs/OPERATOR_RUNBOOK.md) — Adapter halts, `uncertain_usd` reconciliation, `reissue` vs. `replace`, and offline receipt/`cost-diff` commands
- [docs/MERIDIAN_LAYER4_SPEC.md](docs/MERIDIAN_LAYER4_SPEC.md) — Architecture specification and 8-gate roadmap
- [docs/GATE6_SERVICE.md](docs/GATE6_SERVICE.md) — HTTP API and Docker stack guide
- [docs/REMEDIATION_MATRIX.md](docs/REMEDIATION_MATRIX.md) — Security/reliability controls mapped to passing tests

# Meridian

Reliability-first 4-tier LLM pipeline (L1-L4) built with Python 3.12+, uv, FastAPI, PostgreSQL 16, and LiteLLM.

**Maturity:** Gates 1-8 implemented (Local Mock MVP, PostgreSQL ledger & idempotency, live LiteLLM client, HTTP API & Docker stack, CI & security hardening, and Gate 8 deterministic evaluation harness). Live model quality benchmarking awaits real provider credentials and budget approval.

## Quickstart (Mock Mode)

```powershell
uv sync --locked
$env:MOCK_LLM = "true"
uv run pytest --cov=meridian --cov-branch --cov-report=term-missing
```

## CI & Verification

```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy --strict src tests
uv run mypy --strict scripts
uvx --from pip-audit pip-audit
```

## Documentation

- docs/MERIDIAN_LAYER4_SPEC.md - Architecture specification and 8-gate roadmap
- docs/GATE6_SERVICE.md - HTTP API and Docker stack guide
- docs/REMEDIATION_MATRIX.md - Security/reliability controls mapped to passing tests

# Remediation matrix

Gate 7 evidence map (tests run in CI with mock mode and no provider credentials).

| Risk / defect | Control | Passing tests |
|---|---|---|
| Prompt injection and unsafe input | Deterministic input guard | `tests/unit/test_guards.py`; `tests/security/test_input_output_guards.py` |
| Output leakage and unmet requirements | Output guard and secret scrubbing | `tests/unit/test_guards.py`; `tests/security/test_input_output_guards.py` |
| Budget cap races and accounting | Atomic Postgres ledger and mock ledger checks | `tests/unit/test_budgets.py`; `tests/integration/test_postgres_ledger.py` |
| Route manipulation | Deterministic routing policy | `tests/unit/test_routing.py` |
| Retry/cost uncertainty | Bounded attempt state machine | `tests/unit/test_execution.py`; `tests/unit/test_litellm_client.py` |
| API auth, limits and idempotency | API validation and ownership checks | `tests/unit/test_api.py`; `tests/integration/test_api_pg.py` |
| Container secret boundaries | Compose configuration assertions | `tests/unit/test_docker_config.py` |

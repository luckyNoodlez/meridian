# Changelog

All notable changes to Meridian (`meridian-pipeline`) are documented in this file.

## [0.1.0] - 2026-12-28

### Added
- 4-tier LLM pipeline with local mock MVP, Postgres-backed ledger, live LiteLLM client, and FastAPI HTTP API / Docker setup (Gates 1–8).
- Tamper-evident `RunReceipt` schema with canonical SHA-256 hashing and offline constant-time verification (`meridian verify [--json]`).
- `meridian wrap` subprocess execution with preserved exit codes and receipt emission.
- Loopback HTTP/CONNECT egress-blocking proxy (`meridian wrap --egress block`) that denies proxy-aware outbound requests with `403 Forbidden` and records `status="denied"` / `denial_reason="egress_blocked_<K>"`.
- `meridian cost-diff` for offline, `Decimal`-exact USD cost comparison with `--format {markdown,json}` and `--fail-over-usd` gating.
- `meridian receipt markdown --github-comment` for rendering signed receipt summaries and sticky PR comments.
- Fork-safe GitHub Actions `pr-receipt` job running smoke receipts, offline verification, cost-diff gating, and sticky PR comments.
- Documentation in `docs/VERIFY_JSON_SCHEMA.md` and `SECURITY.md`.
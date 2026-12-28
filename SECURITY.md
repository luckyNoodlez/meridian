# Security Policy

## Threat Model & Guarantees

Meridian focuses on tamper-evident execution records and cost reconciliation:

- **Offline receipt verification (`meridian verify`):** Validates `RunReceipt` JSON files using a constant-time SHA-256 comparison (`hmac.compare_digest`) against `compute_receipt_hash()`. No database or network access is required.
- **Wrapped command egress control (`meridian wrap --egress block`):** Spawns a loopback HTTP/CONNECT proxy that returns `403 Forbidden` and sets `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` (upper and lower case) plus empty `NO_PROXY`.
  - **Scope limitation:** This intercepts proxy-aware HTTP clients (`urllib`, `requests`, `httpx`, `curl`, etc.) **only**. It does not block raw sockets or subprocesses that explicitly ignore proxy environment variables.
- **Exit-code semantics:** On non-zero subprocess exits, `status="released"` / `denial_reason="exit_code_<N>"` records the subprocess exit code only—it does not prove an external request was never dispatched.
- **SQL safety:** `postgres_store.py` assembles SQL only from module-level column constants; all runtime values are bound `%s` parameters.
- **CI permissions:** The `pr-receipt` workflow job scopes `pull-requests: write` to that job only and skips posting comments on fork PRs (`github.event.pull_request.head.repo.full_name == github.repository`).

## Reporting a Vulnerability

Please do not open public issues for security vulnerabilities. Report suspected vulnerabilities privately to the repository maintainers via GitHub Security Advisories (or directly to the repo owner).
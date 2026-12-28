# `meridian verify --json` Output Schema

`meridian verify <receipt.json> --json` validates a `RunReceipt` JSON file offline (no database or API keys required) using a constant-time SHA-256 comparison against `receipt.compute_receipt_hash()`.

## Output Payload

```json
{
  "base_commit": "0000000000000000000000000000000000000000",
  "counts": {
    "adapter_incidents": 0,
    "events": 0,
    "operations": 1,
    "overcommitted_scopes": 0,
    "quarantine_records": 0,
    "reaper_log": 0,
    "refused_publications": 0,
    "verdicts": 0
  },
  "expected_hash": "<64-char lowercase sha256 hex>",
  "manifest_revision": "wrap-rev-1",
  "receipt_hash": "<64-char lowercase sha256 hex or null>",
  "run_id": "wrap-run-001",
  "valid": true
}
```

### Fields

| Field | Type | Description |
|---|---|---|
| `valid` | `bool` | `true` iff `receipt_hash` is present, non-empty, and matches `expected_hash` via `hmac.compare_digest`. |
| `run_id` | `str` | Receipt run identifier. |
| `manifest_revision` | `str` | Manifest revision recorded in the receipt. |
| `base_commit` | `str` | Base commit SHA recorded in the receipt. |
| `expected_hash` | `str` | Canonical SHA-256 hash computed from the receipt body. |
| `receipt_hash` | `str \| null` | Hash stored in the input file. |
| `counts` | `object` | Item counts for `operations`, `events`, `verdicts`, `refused_publications`, `quarantine_records`, `reaper_log`, `overcommitted_scopes`, and `adapter_incidents`. |

## Exit Codes

- `0`: Receipt is valid (`valid: true`).
- `1`: Receipt parsed successfully, but `receipt_hash` is missing or does not match `expected_hash` (`valid: false`).
- `EXIT_CONFIG`: File could not be read or JSON failed `RunReceipt` validation (error printed to `stderr`, no JSON payload emitted).

## `meridian wrap` Exit-Code & Egress Semantics

When running `meridian wrap [--egress {off,block}] -- <command>`, the subprocess exit code is preserved and recorded on the single `tool` operation with the following precedence:

- Non-zero exit code `N` (regardless of blocked requests): `status="released"`, `denial_reason="exit_code_<N>"`.
- Exit code `0` with `--egress block` and `K > 0` intercepted requests: `status="denied"`, `denial_reason="egress_blocked_<K>"`.
- Exit code `0` with no intercepted requests: `status="reconciled"`, `denial_reason=null`.

> **Note:** `--egress block` runs a loopback HTTP/CONNECT proxy that returns `403 Forbidden` and sets `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` (upper and lower case) plus empty `NO_PROXY`. This covers proxy-aware HTTP clients (`urllib`, `requests`, `httpx`, `curl`, etc.) **only**—it does not block raw sockets or processes that ignore proxy environment variables.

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

## `meridian wrap` Exit-Code Semantics

When running `meridian wrap -- <command>`, the subprocess exit code is preserved and recorded on the single `tool` operation:

- Exit code `0`: `status="reconciled"`, `denial_reason=null`.
- Non-zero exit code `N`: `status="released"`, `denial_reason="exit_code_<N>"`.

> **Note:** For `meridian wrap`, `status="released"` records the wrapped subprocess non-zero exit code only. It does **not** claim "proven never dispatched" until real egress interception is wired.

# Meridian Operator Runbook

Concise operational guide for running Meridian in production and inspecting offline receipts.

---

## 1. Adapter Halts (`adapter_health`)

When a provider returns spend exceeding `max_usd` (`overcharge`) or output tokens exceeding `max_output_tokens` (`token_anomaly`), `SpendingGateway` persists a row in `adapter_incidents` and sets `adapter_health.state = 'halted'`.

- **Fail-closed behavior:** New admissions for a halted adapter return `status = 'adapter_halted'` with zero reservations created. Startup seeding (`seed_adapter_health`) uses `ON CONFLICT (adapter) DO NOTHING`, so restarts **never** clear an existing halt.
- **Inspect incidents:**
  ```sql
  SELECT adapter, state, halted_at, halt_reason
  FROM adapter_health
  WHERE state = 'halted';

  SELECT incident_id, adapter, operation_id, kind, max_usd, actual_usd, detail, created_at
  FROM adapter_incidents
  ORDER BY created_at DESC
  LIMIT 20;
  ```
- **Resume an adapter** (only after confirming root cause and reconciling affected pricing/limits):
  ```sql
  UPDATE adapter_health
     SET state = 'active', halted_at = NULL, halt_reason = NULL, updated_at = now()
   WHERE adapter = '<adapter-name>';
  ```
- **Reaper rule:** `reaper.py` never modifies `adapter_health` or `adapter_incidents`.

---

## 2. Reconciling `uncertain_usd` (`settle-uncertain`)

In-flight failures (timeouts, dropped streams, missing usage, expired executing leases) keep `uncertain_usd = max_usd` booked against every cap. They are **never** silently refunded to `$0`.

Requires `MOCK_LLM=false` and `DATABASE_URL`:

```powershell
# 1. List oldest-first uncertain reservations
uv run meridian settle-uncertain --list --limit 100

# 2. Preview settlement against the provider invoice/usage console (no DB write)
uv run meridian settle-uncertain `
  --reservation-id <RESERVATION_ID> `
  --actual-usd 0.01234000 `
  --reason "invoice INV-2026-12 line 4" `
  --dry-run

# 3. Apply settlement (irreversible; appends to operation_ledger_events as actor=operator)
uv run meridian settle-uncertain `
  --reservation-id <RESERVATION_ID> `
  --actual-usd 0.01234000 `
  --reason "invoice INV-2026-12 line 4"
```

If `--actual-usd` exceeds the reserved estimate, Meridian prints a warning and records `budget_overrun` when a cap is exceeded.

**Stale lease cleanup (`reap-reservations`):**

```powershell
# Count stale reservations without mutating state
uv run meridian reap-reservations --ttl-seconds 120 --dry-run

# Release expired 'reserved' rows and move expired 'executing' rows to 'uncertain'
uv run meridian reap-reservations --ttl-seconds 120 --limit 500
```

---

## 3. `reissue` vs. `replace`

Meridian keeps these two recovery contracts strictly separate:

| Action | Method | `operation_id` / Reservation / Epoch | When to Use |
|---|---|---|---|
| **Reissue** | `SpendingGateway.reissue_dispatch()` | Reuses the **same** `operation_id`, reservation, and `workspace_epoch` | Safe receiver with `idempotency_key`, or explicit operator runbook override (`allow_sync_reissue_runbook=True`). |
| **Replace** | `WorkspaceFencer.replace()` | Allocates a **new** `operation_id`, reservation, and epoch (revoke-first inside a savepoint) | Quarantined `uncertain` op where replacement is allowed (`receiver_idempotency_valid`, `stage_allows_replacement`, `not duplicate_effects_harmful`). Rolls back cleanly on admission denial. |

Synchronous OpenAI/Anthropic calls lack submission idempotency keys: leave them `uncertain` until verified via invoice/usage console rather than silently issuing a duplicate charge.

---

## 4. Receipt Verification & `cost-diff` (Offline, No Postgres)

```powershell
# Verify a RunReceipt canonical SHA-256 hash (constant-time check)
uv run meridian verify head_receipt.json
uv run meridian verify head_receipt.json --json

# Compare baseline vs. candidate receipts (Decimal-exact USD delta)
uv run meridian cost-diff base_receipt.json head_receipt.json
uv run meridian cost-diff base_receipt.json head_receipt.json --format json

# Fail CI (exit 1) when actual spend increases above a threshold
uv run meridian cost-diff base_receipt.json head_receipt.json --fail-over-usd 0.10
```

For PR automation without PostgreSQL, see the composite action in [action.yml](../action.yml) (`uses: luckyNoodlez/meridian@v0.1.1`).

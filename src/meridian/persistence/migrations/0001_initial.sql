-- MERIDIAN v1.0 authoritative Postgres 16 schema (spec 6.1 + Gate 4 additions).
--
-- Applied by `meridian migrate` (src/meridian/persistence/migrate.py), which
-- runs each file once inside one transaction and records it with a SHA-256
-- checksum in schema_migrations. Never edit an applied migration: add 0002_*.
--
-- Names are unqualified on purpose: objects land in the connection's
-- search_path (the integration tests use a throwaway schema).
--
-- Money is NUMERIC(12, 8) everywhere (never float). Budget counters may only
-- move through the ledger code paths in persistence/postgres_store.py, which
-- lock rows in the canonical order
--     idempotency_keys -> daily_budgets -> caller_daily_budgets -> runs
--     -> budget_reservations
-- and never hold a lock across network I/O.
--
-- Gate 4 additions to the spec DDL ([D], noted inline):
--   * budget_ledger_events: append-only journal of every counter movement;
--   * consistency CHECKs on budget_reservations;
--   * run_id lookup indexes.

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
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- [D] actual_usd is known exactly when (and only when) the row is reconciled.
    CONSTRAINT budget_reservations_actual_iff_reconciled
        CHECK ((status = 'reconciled') = (actual_usd IS NOT NULL))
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

-- [D] Append-only journal: one row per reservation state change, carrying the
-- exact deltas applied to the three counter rows in the same transaction.
-- SUM(deltas) per budget_date / caller / run must equal the counters.
CREATE TABLE IF NOT EXISTS budget_ledger_events (
    event_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reservation_id   TEXT NOT NULL REFERENCES budget_reservations(reservation_id),
    run_id           TEXT NOT NULL REFERENCES runs(run_id),
    caller_id        TEXT NOT NULL,
    budget_date      DATE NOT NULL,
    from_status      TEXT CHECK (from_status IN ('reserved', 'executing', 'reconciled', 'uncertain', 'released_unexecuted')),
    to_status        TEXT NOT NULL CHECK (to_status IN ('reserved', 'executing', 'reconciled', 'uncertain', 'released_unexecuted')),
    reserved_delta   NUMERIC(12, 8) NOT NULL,
    settled_delta    NUMERIC(12, 8) NOT NULL,
    uncertain_delta  NUMERIC(12, 8) NOT NULL,
    actor            TEXT NOT NULL CHECK (actor IN ('worker', 'reaper', 'operator')),
    reason           TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION meridian_forbid_ledger_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'budget_ledger_events is append-only (% refused)', TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$;

DROP TRIGGER IF EXISTS budget_ledger_events_append_only ON budget_ledger_events;
CREATE TRIGGER budget_ledger_events_append_only
    BEFORE UPDATE OR DELETE ON budget_ledger_events
    FOR EACH ROW EXECUTE FUNCTION meridian_forbid_ledger_mutation();

CREATE INDEX IF NOT EXISTS idx_runs_expires_at ON runs(expires_at);
CREATE INDEX IF NOT EXISTS idx_res_inflight ON budget_reservations(status, updated_at)
    WHERE status IN ('reserved', 'executing');
CREATE INDEX IF NOT EXISTS idx_res_run_id ON budget_reservations(run_id);
CREATE INDEX IF NOT EXISTS idx_idem_run_id ON idempotency_keys(run_id);
CREATE INDEX IF NOT EXISTS idx_attempts_run_id ON model_attempts(run_id);
CREATE INDEX IF NOT EXISTS idx_node_events_run_id ON node_events(run_id);
CREATE INDEX IF NOT EXISTS idx_ledger_events_reservation ON budget_ledger_events(reservation_id);

# Gate 6: HTTP service, Docker stack and live gateway verification

Status legend as in the spec: **[V]** verified here with real output, **[D]** design
decision taken in Gate 6, **[A]** assumption to tune, **[U]** still unverified.

## 1. HTTP API (`meridian.api`)

Run it with `uvicorn meridian.api.app:create_app --factory` (the image does this).
Interactive docs (`/docs`, `/redoc`, `/openapi.json`) are disabled.

| Method + path | Auth | Purpose |
|---|---|---|
| `GET /health/live` | none | Process liveness only (Docker healthcheck). |
| `GET /health/ready` | bearer | Live mode: DB `SELECT 1` + LiteLLM `/health/liveliness`, each bounded by `api.readiness_timeout_s`. Mock mode: no probes. 200 or 503, `{status, mode, checks}`. |
| `POST /v1/runs` | bearer | Runs the pipeline. `Idempotency-Key` header required (16-128 of `A-Za-z0-9._-`), `Content-Type: application/json`, strict `PipelineRequest` body. |
| `GET /v1/runs/{run_id}` | bearer | Owner only (others get 404). Running: 202 + `Retry-After: 5`; finished: the stored response. |

[D] The path is `/v1/runs` as written in the spec (the Gate 6 request said `/v1/run`).

**Request order on `POST /v1/runs`:** authenticate (401 + `WWW-Authenticate`) ->
per-caller token bucket (429 + `Retry-After`) -> Idempotency-Key -> Content-Type ->
strict JSON parse (422 naming top-level fields only, never values) -> draining check
(503) -> in-flight limit (429 at capacity) -> `runner.execute`.

**Idempotency:** same caller + same key + same body -> the stored response is replayed
with `Idempotency-Replayed: true` and no new gateway call or reservation; same key with
a different body -> 409; same key while the first run is still running -> 409
(in progress). Keys are scoped per caller.

**Status codes:** `ok`, `ok_with_warnings`, `clarification_required` -> 200; failures use
the Gate 1 error map (402 budget, 413 body, 422 input rejected/invalid, 429 rate,
502 tier/output/schema, 503 dependency/persistence, 504 deadline). Body size is capped
twice: a declared `Content-Length` above `limits.max_body_bytes` is refused before the
app reads anything, and chunked bodies are cut off at the same limit. Both return the
JSON error envelope.

**No leakage:** error bodies are the fixed `ErrorEnvelope` (code, message, run_id,
violation categories). Unhandled exceptions return a generic 500; the log line carries
the exception type name only. Logs are one-line JSON with scalar `extra` fields
(ids, counts, durations, codes); the task text, tokens and exception messages are
never logged (tests assert this). Every response has `Cache-Control: no-store` and
`X-Content-Type-Options: nosniff`.

**Auth [D]:** `MERIDIAN_CALLER_KEY_HASHES` holds `caller_id:sha256hex:daily_cap`
entries; tokens are hashed and compared with `hmac.compare_digest` against every
entry. Required in both modes (the HTTP API always authenticates).

**Startup/shutdown:** the lifespan opens the psycopg pool (live mode) and the LiteLLM
httpx client via `open_pipeline_runner`, and fails fast on bad config. On shutdown it
stops admitting runs (503), waits up to 30 s for in-flight runs, then closes the client
and pool. uvicorn's `--timeout-graceful-shutdown 380` exceeds the 360 s full deadline,
and compose's `stop_grace_period: 400s` exceeds that.

**Limits [A]:** `max_inflight_runs`, `per_caller_tokens_per_minute`, `per_caller_burst`
from `policy.yaml` are process-local (one api replica in v1.0). The daily caps remain
enforced atomically in Postgres.

## 2. Gate 1-5 follow-ups closed

- **CostSummary from the ledger:** after a live run the response's `cost` is rebuilt
  from the ledger (`RunCostReader.run_cost`): `reserved_usd`, `actual_reported_usd`
  (settled), `uncertain_usd`, `estimated_usd`, `budget_overrun`. Any uncertain or
  still-reserved amount makes `cost.status = "uncertain"` (never `$0`).
- **Output limits in `config/policy.yaml`** (`output_limits:`), validated at load
  (`max_output_bytes >= max_output_chars`) and fed to `OutputGuard.from_policy`.
- **`meridian settle-uncertain`** (operator, live mode only, refuses `MOCK_LLM=true`):

  ```
  meridian settle-uncertain --list [--limit 100]
  meridian settle-uncertain --reservation-id <id> --actual-usd 0.0123 --reason "provider invoice 2026-12" [--dry-run]
  ```

  Moves one `uncertain` reservation to `reconciled` with the given amount via the
  append-only ledger journal (`actor = operator`). Anything not `uncertain` -> exit 5,
  nothing changed.

## 3. Docker stack (`docker/`)

| Service | Image (tag + digest, checked 2026-12-17) | Networks | Host ports |
|---|---|---|---|
| `api` | `meridian-api:gate6`, built from `python:3.13.18-slim-trixie@sha256:168d3a5d...` | edge_net, backend_internal | `127.0.0.1:8000` |
| `migrate` (one-shot) | same image, `meridian migrate` | backend_internal | none |
| `postgres` | `postgres:16.16-alpine@sha256:32d89e53...` | backend_internal | none |
| `litellm` | `ghcr.io/berriai/litellm:v1.108.32@sha256:82cf850e...` (LTS line) | backend_internal, provider_egress | none |

`backend_internal` is `internal: true`. Provider keys (`L*_API_KEY`) exist only in the
litellm container; the api gets `DATABASE_URL`, `LITELLM_BASE_URL`, `LITELLM_MASTER_KEY`,
caller-key hashes and the log level. `tests/unit/test_docker_config.py` fails on drift
in any of these rules, on an unpinned image, or if the smoke LiteLLM config differs from
the production one by anything other than `api_base`.

```
cp .env.example .env      # fill POSTGRES_PASSWORD (URL-safe), LITELLM_MASTER_KEY,
                          # MERIDIAN_CALLER_KEY_HASHES, L*_MODEL / L*_API_KEY
docker compose -f docker/compose.yaml --env-file .env up -d --build
```

Live mode still refuses to start while `config/pricing.yaml` has unpriced aliases
[U31]. `docker/compose.mock.yaml` runs the api alone with `MOCK_LLM=true` (no
postgres, no litellm, no keys).

Known limits [D]:
- edge_net is a normal bridge (a published port needs one), so Docker does not block
  the api container's own egress. The api only ever calls `LITELLM_BASE_URL`.
- The LiteLLM container runs as the image's default user (root) with `cap_drop: ALL`
  and `no-new-privileges`. With `--read-only --user 65534` the v1.108.32 proxy loaded
  its models and then exited, so neither is set.
- The image build needs `docker build --secret id=build_ca,src=<ca.pem>` only behind a
  TLS-intercepting proxy; nothing secret is stored in a layer.

## 4. Smoke test against the real LiteLLM image

```
python scripts/smoke/run_smoke.py static     # compose config checks only
python scripts/smoke/run_smoke.py mock       # api alone, MOCK_LLM=true
python scripts/smoke/run_smoke.py live       # postgres + REAL LiteLLM + stub provider
```

Needs Docker Compose v2.24+ (for `!override`) and Python 3.12+; works the same from
PowerShell on Windows. It generates throwaway secrets into a temp env file, never prints
them, and runs `down -v` at the end (`--keep` to inspect). `--no-build` reuses an
existing `meridian-api:gate6`; `--litellm-image REF` swaps the registry (keep the same
digest), e.g. `docker.io/litellm/litellm:v1.108.32@sha256:82cf850e...` when ghcr.io
is unreachable.

`live` replaces the real providers with `scripts/smoke/stub_provider.py` (an
OpenAI-compatible stub on `provider_egress` that counts calls and can return 500/429)
and synthetic prices (`scripts/smoke/pricing.synthetic.yaml`, not real prices).

Results on 2026-12-17, LiteLLM v1.108.32 (digest `82cf850e...`, pulled from the
docker.io mirror with the identical digest):

| Check | Result |
|---|---|
| U01 `model: os.environ/...` interpolation | [V] upstream saw the env-provided model id |
| U02 only `model`, `messages`, `max_tokens` reach the provider | [V] |
| U05 caching off | [V] 2 identical calls -> 2 upstream calls |
| Zero hidden retries, provider 500 | [V] proxy 500 after exactly 1 upstream call |
| Zero hidden retries, provider 429 | [V] proxy 429 after exactly 1 upstream call |
| `x-litellm-attempted-retries` / `-fallbacks` / `x-litellm-model-group` | [V] `0` / `0` / alias |
| Unknown alias | [V] 400, 0 upstream calls |
| `allowed_routes` | [V] `/key/generate` and `/models` -> 403 |
| U32 usage pass-through | [V] provider usage incl. reasoning/cached details passed through |
| U32 provider omits usage | [V] **LiteLLM fabricates `{prompt_tokens:0, completion_tokens:0}`** |
| API over the stack | [V] ready (db ok, gateway ok), run reconciled from ledger, replay, 409, 402, 429 |
| API run where the provider omits usage | [V] after the fix below: 200, `cost.reconciliation_status = uncertain`, `uncertain_usd` = the estimate, nothing settled at $0 |

Fix from the U32 finding: `LiteLLMClient` now treats zero prompt tokens (or zero
completion tokens with non-empty content) as missing usage, and trusts
`x-litellm-response-cost` only alongside real usage. Such attempts stay **uncertain**
instead of settling at $0. `x-litellm-response-cost` was absent on successful calls for
an unpriced stub model and `"0"` on error responses, so it is never the sole basis for
`$0`.

Still [U]: real provider behaviour behind LiteLLM (pricing [U31], provider-specific
usage fields), which needs real keys and real prices.

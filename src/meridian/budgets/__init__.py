"""Budget estimation, the reservation state machine and the in-memory ledger.

The authoritative Postgres ledger lives in ``persistence/postgres_store.py``;
both ledgers share the transition rules and counter math defined here.
"""

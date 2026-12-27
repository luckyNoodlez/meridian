"""Offline unit tests covering error-guard branches in migrate.py and reaper.py."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from importlib import resources
from types import TracebackType
from typing import Any

import psycopg
import pytest

from meridian.execution.reaper import ReapCandidate, Reaper
from meridian.persistence import migrate as migrate_mod
from meridian.persistence.migrate import Migration, MigrationError, _verify_checksums


class _FakeEntry:
    def __init__(self, name: str, text: str = "SELECT 1;") -> None:
        self.name = name
        self._text = text

    def read_text(self, encoding: str = "utf-8") -> str:
        _ = encoding
        return self._text


class _FakeFolder:
    def __init__(self, entries: list[_FakeEntry]) -> None:
        self._entries = entries

    def joinpath(self, _sub: str) -> _FakeFolder:
        return self

    def iterdir(self) -> list[_FakeEntry]:
        return self._entries


def test_load_migrations_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    # Non-.sql entry skipped + bad filename raises
    monkeypatch.setattr(
        resources,
        "files",
        lambda _pkg: _FakeFolder([_FakeEntry("README.md"), _FakeEntry("bad.sql")]),
    )
    with pytest.raises(MigrationError, match="bad migration file name"):
        migrate_mod.load_migrations()

    # Duplicate version raises
    monkeypatch.setattr(
        resources,
        "files",
        lambda _pkg: _FakeFolder([_FakeEntry("0001_first.sql"), _FakeEntry("0001_dup.sql")]),
    )
    with pytest.raises(MigrationError, match="duplicate migration version"):
        migrate_mod.load_migrations()

    # Empty folder raises
    monkeypatch.setattr(
        resources,
        "files",
        lambda _pkg: _FakeFolder([_FakeEntry("notes.txt")]),
    )
    with pytest.raises(MigrationError, match="no migrations are packaged"):
        migrate_mod.load_migrations()


def test_verify_checksums_unknown_version_raises() -> None:
    migs = (Migration("0001", "0001_init.sql", "SELECT 1;"),)
    with pytest.raises(MigrationError, match="unknown to this build"):
        _verify_checksums(migs, {"9999": "abc"})


class _FakeCursor:
    def __init__(
        self,
        row: tuple[Any, ...] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self._row = row
        self._rows = rows or []

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeTx:
    async def __aenter__(self) -> _FakeTx:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class _TableConn:
    def __init__(
        self,
        one: dict[str, tuple[Any, ...] | None] | None = None,
        many: dict[str, list[tuple[Any, ...]]] | None = None,
    ) -> None:
        self._one = one or {}
        self._many = many or {}

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    async def execute(self, query: str, _params: tuple[Any, ...] = ()) -> _FakeCursor:
        for key, rows in self._many.items():
            if key in query:
                return _FakeCursor(rows=rows)
        for key, row in self._one.items():
            if key in query:
                return _FakeCursor(row=row)
        return _FakeCursor()

    async def __aenter__(self) -> _TableConn:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class _FakeDb:
    def __init__(self, conn: _TableConn) -> None:
        self._conn = conn

    def connection(self, *, operation: str = "") -> _TableConn:
        _ = operation
        return self._conn


@pytest.mark.anyio
async def test_migrate_sql_error_wrapped(monkeypatch: pytest.MonkeyPatch) -> None:
    mig = Migration("0001", "0001_init.sql", "INVALID SQL;")
    monkeypatch.setattr(migrate_mod, "load_migrations", lambda: (mig,))

    class _ErrConn(_TableConn):
        async def execute(self, query: str, _params: tuple[Any, ...] = ()) -> _FakeCursor:
            if query == "INVALID SQL;":
                raise psycopg.ProgrammingError("boom")
            return _FakeCursor(rows=[])

    db: Any = _FakeDb(_ErrConn())
    with pytest.raises(MigrationError, match="failed \\(SQLSTATE"):
        await migrate_mod.migrate(db)


def _reaper(conn: _TableConn) -> Reaper:
    def _factory() -> Any:
        return conn

    return Reaper(conn_factory=_factory)


def _cand(op_id: str) -> ReapCandidate:
    return ReapCandidate(
        operation_id=op_id,
        run_id="r1",
        reservation_id="res-1",
        virtual_key_id=1,
        manifest_revision="rev-1",
        max_usd=Decimal("0.10"),
        workspace_epoch=None,
        lease_expired_at=datetime(2026, 12, 27, tzinfo=UTC),
    )


@pytest.mark.anyio
async def test_reaper_skipped_and_guard_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _TableConn()

    def _factory() -> Any:
        return conn

    reaper = Reaper(conn_factory=_factory)

    async def _cands(_conn: Any) -> list[ReapCandidate]:
        return [_cand("op-1")]

    async def _false(_c: ReapCandidate) -> bool:
        return False

    monkeypatch.setattr(reaper, "fetch_expired_reserved_candidates", _cands)
    monkeypatch.setattr(reaper, "_reap_single_reserved", _false)
    rel, skip = await reaper.reap_expired_reserved()
    assert rel == []
    assert skip == ["op-1"]

    monkeypatch.setattr(reaper, "fetch_expired_executing_candidates", _cands)
    monkeypatch.setattr(reaper, "_reap_single_executing", _false)
    quar, skip2 = await reaper.reap_expired_executing()
    assert quar == []
    assert skip2 == ["op-1"]


@pytest.mark.anyio
async def test_reaper_single_reserved_guards() -> None:
    c = _cand("op-r")

    # Lock not acquired
    conn_nolock = _TableConn(one={"pg_try_advisory_xact_lock": (False,)})
    assert await _reaper(conn_nolock)._reap_single_reserved(c) is False

    # Missing op/br row
    conn_missing = _TableConn(
        one={
            "pg_try_advisory_xact_lock": (True,),
            "FROM operations": None,
            "FROM budget_reservations": None,
        },
        many={"FROM operation_scopes": []},
    )
    assert await _reaper(conn_missing)._reap_single_reserved(c) is False

    # Non-reserved or not expired
    conn_not_exp = _TableConn(
        one={
            "pg_try_advisory_xact_lock": (True,),
            "FROM operations": ("reserved",),
            "FROM budget_reservations": (
                "reserved",
                "c1",
                datetime(2026, 12, 27, tzinfo=UTC).date(),
                Decimal("0.10"),
                datetime(2026, 12, 27, tzinfo=UTC),
                False,
            ),
        },
        many={"FROM operation_scopes": []},
    )
    assert await _reaper(conn_not_exp)._reap_single_reserved(c) is False


@pytest.mark.anyio
async def test_reaper_single_executing_guards() -> None:
    c = _cand("op-e")

    # Lock not acquired
    conn_nolock = _TableConn(one={"pg_try_advisory_xact_lock": (False,)})
    assert await _reaper(conn_nolock)._reap_single_executing(c) is False

    # Missing op/br row
    conn_missing = _TableConn(
        one={
            "pg_try_advisory_xact_lock": (True,),
            "FROM operations": None,
            "FROM budget_reservations": None,
        },
        many={"FROM operation_scopes": []},
    )
    assert await _reaper(conn_missing)._reap_single_executing(c) is False

    # Non-executing or not expired
    conn_not_exp = _TableConn(
        one={
            "pg_try_advisory_xact_lock": (True,),
            "FROM operations": ("executing", "rev-1"),
            "FROM budget_reservations": (
                "executing",
                "c1",
                datetime(2026, 12, 27, tzinfo=UTC).date(),
                Decimal("0.10"),
                datetime(2026, 12, 27, tzinfo=UTC),
                False,
            ),
        },
        many={"FROM operation_scopes": []},
    )
    assert await _reaper(conn_not_exp)._reap_single_executing(c) is False

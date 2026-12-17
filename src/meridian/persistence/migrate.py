"""Idempotent forward-only SQL migration runner (``meridian migrate``).

* Migrations are the ``NNNN_name.sql`` files shipped in
  ``meridian/persistence/migrations/``, applied in version order.
* Each file runs in ONE transaction together with its ``schema_migrations``
  row, so a failed migration leaves nothing half-applied.
* A transaction-level advisory lock serialises concurrent runners.
* Applied files are checksummed (SHA-256); an applied migration whose file
  changed afterwards is an error, never silently skipped or re-run.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from importlib import resources
from typing import Final

import psycopg

from meridian.errors import InternalError
from meridian.persistence.postgres_store import Conn, PostgresDatabase

_FILE_NAME: Final = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")
# Arbitrary constant key for pg_advisory_xact_lock ("MERIDIAN" in hex-ish).
MIGRATION_LOCK_KEY: Final = 0x4D45524944
BOOTSTRAP_SQL: Final = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version      TEXT PRIMARY KEY,
    checksum     TEXT NOT NULL,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


class MigrationError(InternalError):
    """Safe, fixed-message migration failure."""


@dataclass(frozen=True, slots=True)
class Migration:
    version: str
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class MigrationReport:
    applied: tuple[str, ...]
    already_applied: tuple[str, ...]
    pending: tuple[str, ...] = ()


def load_migrations() -> tuple[Migration, ...]:
    """Packaged migrations in version order (validated names, unique versions)."""
    folder = resources.files("meridian.persistence").joinpath("migrations")
    found: list[Migration] = []
    for entry in folder.iterdir():
        if not entry.name.endswith(".sql"):
            continue
        match = _FILE_NAME.fullmatch(entry.name)
        if match is None:
            raise MigrationError(f"bad migration file name: {entry.name}")
        found.append(Migration(match.group(1), entry.name, entry.read_text(encoding="utf-8")))
    found.sort(key=lambda m: m.version)
    versions = [m.version for m in found]
    if len(set(versions)) != len(versions):
        raise MigrationError("duplicate migration version")
    if not found:
        raise MigrationError("no migrations are packaged")
    return tuple(found)


async def _applied(conn: Conn) -> dict[str, str]:
    cur = await conn.execute("SELECT version, checksum FROM schema_migrations")
    return {str(v): str(c) for v, c in await cur.fetchall()}


def _verify_checksums(migrations: tuple[Migration, ...], applied: dict[str, str]) -> None:
    known = {m.version: m for m in migrations}
    for version, checksum in applied.items():
        migration = known.get(version)
        if migration is None:
            raise MigrationError(f"database has migration {version}, unknown to this build")
        if migration.checksum != checksum:
            raise MigrationError(f"migration {migration.name} changed after it was applied")


async def migrate(
    db: PostgresDatabase,
    *,
    dry_run: bool = False,
    migrations: tuple[Migration, ...] | None = None,
) -> MigrationReport:
    """Apply every pending migration (or only report them with ``dry_run``)."""
    todo = migrations if migrations is not None else load_migrations()
    async with db.connection(operation="migrate") as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
            await conn.execute(BOOTSTRAP_SQL)
        applied_before = await _applied(conn)
        _verify_checksums(todo, applied_before)
        pending = tuple(m.name for m in todo if m.version not in applied_before)
        already = tuple(m.name for m in todo if m.version in applied_before)
        if dry_run:
            return MigrationReport(applied=(), already_applied=already, pending=pending)
        newly: list[str] = []
        for migration in todo:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
                current = await _applied(conn)  # another runner may have won meanwhile
                if migration.version in current:
                    continue
                try:
                    await conn.execute(migration.sql)  # no parameters: multi-statement file
                except (psycopg.ProgrammingError, psycopg.DataError, psycopg.IntegrityError) as exc:
                    # SQLSTATE only: no driver text, no connection details.
                    raise MigrationError(
                        f"migration {migration.name} failed (SQLSTATE {exc.sqlstate})"
                    ) from None
                await conn.execute(
                    "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                    (migration.version, migration.checksum),
                )
                newly.append(migration.name)
    return MigrationReport(applied=tuple(newly), already_applied=already)

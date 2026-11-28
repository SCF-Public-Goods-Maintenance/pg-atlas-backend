"""Tests for the Composer dev-version release cleanup."""

from __future__ import annotations

import importlib.util
import uuid
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from pg_atlas.db_models.base import Visibility
from pg_atlas.db_models.release import Release
from pg_atlas.db_models.repo_vertex import ExternalRepo, Repo
from tests.conftest import get_test_database_url

pytestmark = pytest.mark.skipif(
    not get_test_database_url(),
    reason="PG_ATLAS_DATABASE_URL / PG_ATLAS_TEST_DATABASE_URL not set; skipping database integration tests",
)

_MIGRATION_PATH = (
    Path(__file__).resolve().parents[2]
    / "pg_atlas"
    / "migrations"
    / "versions"
    / "20261128_0930_3e7285a8a619_remove_composer_dev_versions.py"
)


@pytest.fixture
async def connection(db_engine: AsyncEngine) -> AsyncGenerator[AsyncConnection]:
    """
    Yield a connection inside one transaction that is rolled back after the test.

    The migration scans every row of both release tables, so none of its writes may outlive the test.
    """
    async with db_engine.connect() as conn:
        transaction = await conn.begin()
        try:
            yield conn
        finally:
            await transaction.rollback()


async def _seed(connection: AsyncConnection, *rows: Repo | ExternalRepo) -> None:
    """Commit rows in a savepoint of the connection's transaction, so that the test's rollback removes them."""
    async with AsyncSession(bind=connection, expire_on_commit=False, join_transaction_mode="create_savepoint") as session:
        session.add_all(rows)
        await session.commit()


def _entry(purl: str, version: str, release_date: str) -> dict[str, str]:
    """Build one stored release entry as the JSON column holds it."""

    return {"purl": purl, "version": version, "release_date": release_date}


async def _run_upgrade(connection: AsyncConnection, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Load the migration by file name, run its upgrade on the test connection and return the UPDATE statements it sent."""
    spec = importlib.util.spec_from_file_location("remove_composer_dev_versions_migration", _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    updates: list[str] = []

    def _record_update(
        _conn: sa.Connection,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        """Keep every UPDATE statement the upgrade sends."""
        if statement.lstrip().upper().startswith("UPDATE"):
            updates.append(statement)

    def _upgrade(sync_connection: sa.Connection) -> None:
        """Point the migration's ``op.get_bind`` at the test connection and run its upgrade."""
        monkeypatch.setattr(migration.op, "get_bind", lambda: sync_connection)
        event.listen(sync_connection, "before_cursor_execute", _record_update)
        try:
            migration.upgrade()
        finally:
            event.remove(sync_connection, "before_cursor_execute", _record_update)

    await connection.run_sync(_upgrade)

    return updates


def _release_table(table_name: str) -> sa.TableClause:
    """Describe the columns of one release table that the tests read and write."""

    return sa.table(
        table_name,
        sa.column("id", sa.Integer()),
        sa.column("releases", postgresql.JSONB()),
        sa.column("latest_version", sa.String()),
    )


async def _stored_row(connection: AsyncConnection, table_name: str, row_id: int) -> tuple[object, str]:
    """Return the raw ``releases`` JSON and the ``latest_version`` of one row."""
    table = _release_table(table_name)
    row = (await connection.execute(sa.select(table.c.releases, table.c.latest_version).where(table.c.id == row_id))).one()

    return row.releases, row.latest_version


async def _store_raw_releases(connection: AsyncConnection, row_id: int, releases: object) -> None:
    """Overwrite the ``releases`` JSON of one Repo with a payload the ORM column type does not write."""
    table = _release_table("repos")
    await connection.execute(table.update().where(table.c.id == row_id).values(releases=releases))


def _repo(name: str, latest_version: str = "", releases: list[Release] | None = None) -> Repo:
    """Build one public Repo row."""

    return Repo(
        canonical_id=f"pkg:github/test-org/{name}",
        display_name=name,
        visibility=Visibility.public,
        latest_version=latest_version,
        releases=releases,
    )


async def test_upgrade_removes_composer_dev_versions_from_both_tables(
    connection: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Composer branches leave both tables; a branch-only purl keeps its first stored branch as a date-less entry.

    A second upgrade finds nothing left to clean and sends no UPDATE.
    """
    suffix = uuid.uuid4().hex[:8]
    mixed = f"pkg:composer/test-org/mixed-{suffix}"
    tool = f"pkg:npm/test-org-tool-{suffix}"
    # purl types are case-insensitive
    external = f"pkg:Composer/test-org/external-{suffix}"
    mixed_repo = _repo(
        f"mixed-{suffix}",
        "dev-main",
        [
            Release(purl=mixed, version="dev-main", release_date="2026-11-20T08:00:00+00:00"),
            Release(purl=mixed, version="1.1.0", release_date="2026-11-10T08:00:00+00:00"),
            Release(purl=mixed, version="1.x-dev", release_date="2026-11-05T08:00:00+00:00"),
            Release(purl=tool, version="dev-build", release_date="2026-11-01T08:00:00+00:00"),
            Release(purl=mixed, version="1.0.0", release_date="2026-10-01T08:00:00+00:00"),
        ],
    )
    external_repo = ExternalRepo(
        canonical_id=external,
        display_name=f"external-{suffix}",
        latest_version="dev-main",
        releases=[
            Release(purl=external, version="dev-feature", release_date="2026-11-02T08:00:00+00:00"),
            Release(purl=external, version="dev-main", release_date="2026-11-12T08:00:00+00:00"),
        ],
    )
    null_repo = _repo(f"null-{suffix}", "2.0.0", None)
    await _seed(connection, mixed_repo, external_repo, null_repo)
    rows = [("repos", mixed_repo.id), ("external_repos", external_repo.id), ("repos", null_repo.id)]

    await _run_upgrade(connection, monkeypatch)
    after_first = [await _stored_row(connection, table_name, row_id) for table_name, row_id in rows]
    second_updates = await _run_upgrade(connection, monkeypatch)
    after_second = [await _stored_row(connection, table_name, row_id) for table_name, row_id in rows]

    assert after_first == [
        (
            [
                _entry(mixed, "1.1.0", "2026-11-10T08:00:00+00:00"),
                _entry(tool, "dev-build", "2026-11-01T08:00:00+00:00"),
                _entry(mixed, "1.0.0", "2026-10-01T08:00:00+00:00"),
            ],
            "dev-main",
        ),
        ([_entry(external, "dev-feature", "")], "dev-main"),
        (None, "2.0.0"),
    ]
    assert second_updates == []
    assert after_second == after_first


async def test_upgrade_writes_a_rewritten_row_in_merge_releases_order(
    connection: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    A rewritten row ends in ``merge_releases`` order; a row without a Composer branch keeps its stored order.

    Dates compare by their first 19 characters, so entries of the same second keep their stored order; date-less
    entries follow in stored order, and an identity entry comes after them.
    """
    suffix = uuid.uuid4().hex[:8]
    php = f"pkg:composer/test-org/null-first-{suffix}"
    php_tools = f"pkg:composer/test-org/null-first-tools-{suffix}"
    tool = f"pkg:npm/test-org-null-first-{suffix}"
    rewritten_repo = _repo(f"null-first-{suffix}")
    untouched_repo = _repo(f"null-first-npm-{suffix}")
    await _seed(connection, rewritten_repo, untouched_repo)
    # a list sorted on str(release_date) holds a null date ("None") before the ISO dates
    await _store_raw_releases(
        connection,
        rewritten_repo.id,
        [
            {"purl": php, "version": "1.0.0", "release_date": None},
            _entry(php_tools, "dev-main", "2026-11-25T08:00:00+00:00"),
            _entry(php, "2.0.0", "2026-11-01T08:00:00+00:00"),
            _entry(tool, "2.0.0", "2026-11-01T08:00:00Z"),
            _entry(tool, "2.1.0", "2026-11-01T09:00:00Z"),
        ],
    )
    untouched = [
        {"purl": tool, "version": "1.0.0", "release_date": None},
        _entry(tool, "2.0.0", "2026-11-01T08:00:00+00:00"),
    ]
    await _store_raw_releases(connection, untouched_repo.id, untouched)

    await _run_upgrade(connection, monkeypatch)
    rewritten, _ = await _stored_row(connection, "repos", rewritten_repo.id)
    kept, _ = await _stored_row(connection, "repos", untouched_repo.id)

    assert rewritten == [
        _entry(tool, "2.1.0", "2026-11-01T09:00:00Z"),
        _entry(php, "2.0.0", "2026-11-01T08:00:00+00:00"),
        _entry(tool, "2.0.0", "2026-11-01T08:00:00Z"),
        {"purl": php, "version": "1.0.0", "release_date": None},
        _entry(php_tools, "dev-main", ""),
    ]
    assert kept == untouched


async def test_upgrade_keeps_malformed_payloads(
    connection: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed elements stay in the cleaned list as date-less entries; a payload that is no list stays as stored."""
    suffix = uuid.uuid4().hex[:8]
    php = f"pkg:composer/test-org/malformed-{suffix}"
    malformed_repo = _repo(f"malformed-{suffix}")
    object_repo = _repo(f"object-{suffix}")
    await _seed(connection, malformed_repo, object_repo)
    await _store_raw_releases(
        connection,
        malformed_repo.id,
        [
            _entry(php, "dev-main", "2026-11-20T08:00:00+00:00"),
            "not-a-release",
            _entry(php, "1.1.0", "2026-11-10T08:00:00+00:00"),
            {"purl": php, "version": None},
        ],
    )
    payload_object = _entry(php, "dev-main", "2026-11-20T08:00:00+00:00")
    await _store_raw_releases(connection, object_repo.id, payload_object)

    await _run_upgrade(connection, monkeypatch)
    malformed, _ = await _stored_row(connection, "repos", malformed_repo.id)
    payload, _ = await _stored_row(connection, "repos", object_repo.id)

    assert malformed == [_entry(php, "1.1.0", "2026-11-10T08:00:00+00:00"), "not-a-release", {"purl": php, "version": None}]
    assert payload == payload_object

"""
Unit tests for ``pg_atlas.procrastinate.seed_reprocess_sboms``.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import importlib
import os
import sys
from types import SimpleNamespace

import pytest
import pytest_mock
from sqlalchemy.dialects import postgresql

from pg_atlas.db_models.base import SubmissionStatus

# We only need PG_ATLAS_DATABASE_URL during import-time collection for this module.
# Set it temporarily so the module import can proceed, then restore the original env.
_original_pg_atlas_database_url = os.environ.get("PG_ATLAS_DATABASE_URL")
if not _original_pg_atlas_database_url:
    os.environ["PG_ATLAS_DATABASE_URL"] = "postgresql://not:real@localhost:5432/relies_on_mocking"

try:
    _seed_reprocess_module = importlib.import_module("pg_atlas.procrastinate.seed_reprocess_sboms")
finally:
    if not _original_pg_atlas_database_url:
        if _original_pg_atlas_database_url is None:
            del os.environ["PG_ATLAS_DATABASE_URL"]
        else:
            os.environ["PG_ATLAS_DATABASE_URL"] = _original_pg_atlas_database_url

seed_reprocess_failed_sboms = _seed_reprocess_module.seed_reprocess_failed_sboms
seed_reprocess_sboms_by_repository = _seed_reprocess_module.seed_reprocess_sboms_by_repository
_parse_args = _seed_reprocess_module._parse_args


async def test_seed_reprocess_sboms_defers_recent_failed_matches(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mark_mock = mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.mark_stalled_jobs_failed",
        new=mocker.AsyncMock(return_value=0),
    )

    session = mocker.AsyncMock()
    execute_result = mocker.Mock()
    execute_result.scalars.return_value.all.return_value = [
        SimpleNamespace(
            id=42,
            repository_claim="test-org/test-repo-42",
            status=SubmissionStatus.failed,
            error_detail="No such file or directory",
            submitted_at=dt.datetime(2026, 1, 2, tzinfo=dt.UTC),
        ),
        SimpleNamespace(
            id=41,
            repository_claim="test-org/test-repo-41",
            status=SubmissionStatus.failed,
            error_detail="No such file or directory",
            submitted_at=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        ),
    ]
    session.execute = mocker.AsyncMock(return_value=execute_result)

    session_context = mocker.AsyncMock()
    session_context.__aenter__.return_value = session

    factory = mocker.Mock(return_value=session_context)
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.get_session_factory",
        return_value=factory,
    )

    defer_mock = mocker.AsyncMock(side_effect=[True, False])
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.defer_sbom_processing",
        new=defer_mock,
    )

    await seed_reprocess_failed_sboms()

    mark_mock.assert_awaited_once_with(queue_name="sbom")

    stmt = session.execute.call_args.args[0]
    sql = str(
        stmt.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    )

    assert "DISTINCT ON (sbom_submissions.repository_claim)" in sql
    assert "ORDER BY sbom_submissions.repository_claim ASC" in sql
    assert "sbom_submissions.submitted_at DESC" in sql
    assert "sbom_submissions.id DESC" in sql

    first_call = defer_mock.await_args_list[0]
    second_call = defer_mock.await_args_list[1]
    assert first_call.kwargs == {
        "repository_claim": "test-org/test-repo-42",
        "expected_status": SubmissionStatus.failed,
    }
    assert second_call.kwargs == {
        "repository_claim": "test-org/test-repo-41",
        "expected_status": SubmissionStatus.failed,
    }


async def test_seed_reprocess_sboms_skips_defer_when_no_matches(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mark_mock = mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.mark_stalled_jobs_failed",
        new=mocker.AsyncMock(return_value=0),
    )

    session = mocker.AsyncMock()
    execute_result = mocker.Mock()
    execute_result.scalars.return_value.all.return_value = []
    session.execute = mocker.AsyncMock(return_value=execute_result)

    session_context = mocker.AsyncMock()
    session_context.__aenter__.return_value = session

    factory = mocker.Mock(return_value=session_context)
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.get_session_factory",
        return_value=factory,
    )

    defer_mock = mocker.AsyncMock()
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.defer_sbom_processing",
        new=defer_mock,
    )

    await seed_reprocess_failed_sboms()

    mark_mock.assert_awaited_once_with(queue_name="sbom")
    defer_mock.assert_not_awaited()


async def test_seed_reprocess_sboms_by_repository_defers_matching_rows(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mark_mock = mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.mark_stalled_jobs_failed",
        new=mocker.AsyncMock(return_value=0),
    )

    session = mocker.AsyncMock()
    session.scalar = mocker.AsyncMock(
        return_value=SimpleNamespace(
            id=42,
            repository_claim="test-org/test-repo-42",
            status=SubmissionStatus.failed,
        )
    )

    session_context = mocker.AsyncMock()
    session_context.__aenter__.return_value = session

    factory = mocker.Mock(return_value=session_context)
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.get_session_factory",
        return_value=factory,
    )

    defer_mock = mocker.AsyncMock(side_effect=[True, False])
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.defer_sbom_processing",
        new=defer_mock,
    )

    await seed_reprocess_sboms_by_repository(
        repositories=["test-org/test-repo-42"],
        expected_status=SubmissionStatus.failed,
    )

    mark_mock.assert_awaited_once_with(queue_name="sbom")
    assert defer_mock.await_args_list[0].kwargs == {
        "repository_claim": "test-org/test-repo-42",
        "expected_status": SubmissionStatus.failed,
    }


async def test_seed_reprocess_sboms_by_repository_skips_missing_rows(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.mark_stalled_jobs_failed",
        new=mocker.AsyncMock(return_value=0),
    )

    session = mocker.AsyncMock()
    session.scalar = mocker.AsyncMock(return_value=None)
    session_context = mocker.AsyncMock()
    session_context.__aenter__.return_value = session
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.get_session_factory",
        return_value=mocker.Mock(return_value=session_context),
    )

    defer_mock = mocker.AsyncMock()
    mocker.patch(
        "pg_atlas.procrastinate.seed_reprocess_sboms.defer_sbom_processing",
        new=defer_mock,
    )

    await seed_reprocess_sboms_by_repository(["test-org/missing-repo"])

    defer_mock.assert_not_awaited()


def test_parse_args_defaults_to_failed_status(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mocker.patch.object(
        sys,
        "argv",
        ["seed_reprocess_sboms.py", "test-org/test-repo-42", "test-org/test-repo-43"],
    )

    args = _parse_args()

    assert args.repositories == ["test-org/test-repo-42", "test-org/test-repo-43"]
    assert args.expected_status is SubmissionStatus.failed


def test_parse_args_accepts_explicit_status(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mocker.patch.object(
        sys,
        "argv",
        [
            "seed_reprocess_sboms.py",
            "test-org/test-repo",
            "--expected-status",
            "processed",
        ],
    )

    args = _parse_args()

    assert args.repositories == ["test-org/test-repo"]
    assert args.expected_status is SubmissionStatus.processed


def test_parse_args_rejects_processed_status_without_repositories(
    mocker: pytest_mock.MockerFixture,
) -> None:
    mocker.patch.object(
        sys,
        "argv",
        ["seed_reprocess_sboms.py", "--expected-status", "processed"],
    )

    with pytest.raises(SystemExit, match="2"):
        _parse_args()

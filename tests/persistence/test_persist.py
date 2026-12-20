"""
Tests for pg_atlas.ingestion.persist.

Unit tests of helper functions run without a database.

DB integration tests require a live PostgreSQL instance configured via
``PG_ATLAS_DATABASE_URL`` and are automatically skipped when that variable is
absent, so the default ``uv run pytest`` invocation (CI without a DB service)
remains green.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import AsyncGenerator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.base import SubmissionStatus, Visibility
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.release import Release
from pg_atlas.db_models.repo_vertex import ExternalRepo, Repo
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.ingestion.persist import (
    _plan_sbom_edges,
    canonical_id_for_github_repo,
    handle_sbom_submission,
    normalize_spdx_package_id,
    parse_sbom_and_persist_graph,
    strip_purl_version,
)
from pg_atlas.ingestion.spdx import compute_sbom_semantic_hash, parse_and_validate_spdx
from pg_atlas.procrastinate.upserts import find_repo_by_release_purl
from pg_atlas.storage.artifacts import read_artifact
from tests.conftest import get_test_database_url
from tests.db_cleanup import SBOM_DB_TABLE_SPECS, capture_snapshot, cleanup_created_rows

FIXTURES = Path(__file__).parent.parent / "sbom" / "data_fixtures"

_DB_AVAILABLE = bool(get_test_database_url())


@pytest.fixture
async def cleanup_db_rows_for_db_tests(
    db_session: AsyncSession,
) -> AsyncGenerator[None, None]:
    """
    Remove only rows created by DB integration tests in this module.

    This fixture is applied only to DB integration tests in this module.
    """

    snapshot = await capture_snapshot(db_session, SBOM_DB_TABLE_SPECS)
    yield
    await cleanup_created_rows(db_session, SBOM_DB_TABLE_SPECS, snapshot)


def _unique_claims(owner: str = "test-org") -> dict[str, Any]:
    """Return claims with a unique per-invocation repository name to avoid DB conflicts."""
    suffix = uuid.uuid4().hex[:8]
    return {"repository": f"{owner}/test-repo-{suffix}", "actor": "test-user"}


async def _submission_for_payload(
    session: AsyncSession,
    raw_body: bytes,
    claims: dict[str, Any],
) -> SbomSubmission:
    """
    Load the submission row corresponding to one repository-specific payload.
    """

    content_hash_hex = compute_sbom_semantic_hash(raw_body)
    return (
        await session.execute(
            select(SbomSubmission)
            .where(SbomSubmission.sbom_content_hash == content_hash_hex)
            .where(SbomSubmission.repository_claim == claims["repository"])
        )
    ).scalar_one()


# ---------------------------------------------------------------------------
# Unit tests — pure helpers, no DB required
# ---------------------------------------------------------------------------


def test_canonical_id_for_github_repo() -> None:
    """canonical_id_for_github_repo produces a pkg:github PURL."""
    assert canonical_id_for_github_repo("owner/repo") == "pkg:github/owner/repo"
    assert canonical_id_for_github_repo("a/b") == "pkg:github/a/b"


def test_strip_purl_version_strips_at_suffix() -> None:
    """_strip_purl_version removes the @version component."""
    assert strip_purl_version("pkg:pypi/requests@2.32.0") == "pkg:pypi/requests"
    assert strip_purl_version("pkg:github/owner/repo@main") == "pkg:github/owner/repo"
    assert strip_purl_version("pkg:npm/react") == "pkg:npm/react"  # no @ — unchanged


def test_normalize_spdx_package_id_from_purl() -> None:
    """Package normalization returns a versionless ID and the original PURL."""

    class FakeRef:
        reference_type = "purl"
        locator = "pkg:pypi/requests@2.32.0"

    class FakePkg:
        name = "requests"
        external_references = [FakeRef()]

    assert normalize_spdx_package_id(FakePkg()) == (  # pyright: ignore[reportArgumentType]
        "pkg:pypi/requests",
        "pkg:pypi/requests@2.32.0",
    )


def test_normalize_spdx_package_id_fallback() -> None:
    """Package normalization falls back to the lower-cased name when no PURL exists."""

    class FakePkg:
        name = "MyPackage"
        external_references: list[Any] = []

    assert normalize_spdx_package_id(FakePkg()) == ("mypackage", None)  # pyright: ignore[reportArgumentType]


def test_plan_sbom_edges_deduplicates_repeated_nested_relationships() -> None:
    """
    Repeated nested SPDX relationships should collapse to one planned edge.
    """

    parsed = parse_and_validate_spdx((FIXTURES / "graph_relationships.spdx.json").read_bytes())
    duplicated = replace(
        parsed,
        dependency_relationships=parsed.dependency_relationships + (parsed.dependency_relationships[-1],),
    )

    root_edge_targets, nested_edges = _plan_sbom_edges(
        duplicated,
        submitting_repo_id=1,
        spdx_id_to_vertex_id={
            "SPDXRef-github-test-org-test-repo-main-abc123": 1,
            "SPDXRef-dep-a": 2,
            "SPDXRef-dep-b": 3,
        },
        vertex_versions={
            2: "1.0.0",
            3: "2.0.0",
        },
    )

    assert root_edge_targets == {2: "1.0.0"}
    assert nested_edges == [(2, 3, "2.0.0")]


# ---------------------------------------------------------------------------
# DB integration tests
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_valid(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    A valid SPDX 2.3 submission records a pending audit row and defers one job.
    """
    claims = _unique_claims()
    valid_sbom = (FIXTURES / "valid.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)
    result = await handle_sbom_submission(db_session, valid_sbom, claims)

    assert result.repository == claims["repository"]
    assert result.package_count == 2  # requests + httpx in valid.spdx.json

    sub = await _submission_for_payload(db_session, valid_sbom, claims)
    assert sub.status == SubmissionStatus.pending
    assert sub.actor_claim == claims["actor"]
    assert sub.processed_at is None
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = await db_session.scalar(select(Repo).where(Repo.canonical_id == repo_cid))
    assert repo is None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_is_idempotent(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    Re-submitting the same SBOM twice keeps one canonical repo and skips re-enqueueing.
    """
    claims = _unique_claims()
    repo_cid = canonical_id_for_github_repo(claims["repository"])

    # Seed the submitting Repo with the opposite casing to prove lookup reuses its identity.
    stored_repo_cid = repo_cid.swapcase()
    existing_repo = Repo(
        canonical_id=stored_repo_cid,
        display_name="existing spelling",
        visibility=Visibility.public,
        latest_version="",
    )
    db_session.add(existing_repo)
    await db_session.flush()
    existing_repo_id = existing_repo.id

    # Process once so the duplicate submission can exercise the existing semantic-hash guard.
    valid_sbom = (FIXTURES / "valid.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    await handle_sbom_submission(db_session, valid_sbom, claims)
    first_submission = await _submission_for_payload(db_session, valid_sbom, claims)
    await parse_sbom_and_persist_graph(db_session, first_submission.id)

    second_result = await handle_sbom_submission(db_session, valid_sbom, claims)
    assert second_result.message == "duplicate skipped", "An identical SBOM must not be queued twice."

    submissions = (
        (
            await db_session.execute(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == claims["repository"])
                .order_by(SbomSubmission.id.asc())
            )
        )
        .scalars()
        .all()
    )
    assert len(submissions) == 2
    assert submissions[0].status is SubmissionStatus.processed
    assert submissions[1].status is SubmissionStatus.skipped
    assert submissions[1].replaced_by_submission_id == submissions[0].id

    # Query by the seeded ID to prove processing reused the existing vertex, not a new spelling variant.
    repo = await db_session.scalar(select(Repo).where(Repo.id == existing_repo_id))
    assert repo is not None, "The original Repo row should remain after SBOM processing."
    assert repo.canonical_id == stored_repo_cid, "SBOM processing must not rewrite stored canonical-ID casing."
    assert defer_mock.await_count == 1, "The duplicate submission must not enqueue another processing job."


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_immediately_supersedes_older_pending_rows(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """A newer submission marks every older pending submission for the repository skipped."""

    claims = _unique_claims()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    await handle_sbom_submission(db_session, (FIXTURES / "valid.spdx.json").read_bytes(), claims)
    older = await _submission_for_payload(db_session, (FIXTURES / "valid.spdx.json").read_bytes(), claims)

    await handle_sbom_submission(
        db_session,
        (FIXTURES / "github_dep_graph.spdx.json").read_bytes(),
        claims,
    )

    await db_session.refresh(older)
    rows = (
        (
            await db_session.execute(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == claims["repository"])
                .order_by(SbomSubmission.submitted_at.asc(), SbomSubmission.id.asc())
            )
        )
        .scalars()
        .all()
    )

    assert len(rows) == 2
    assert older.status is SubmissionStatus.skipped
    assert older.replaced_by_submission_id is not None

    latest = rows[-1]
    assert latest.status is SubmissionStatus.pending
    assert older.replaced_by_submission_id == latest.id


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_github_dep_graph(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """
    A GitHub Dependency Graph SBOM (with PURL externalRefs and a DESCRIBES
    relationship for the subject package) resolves existing GitHub Repos while
    warning about missing ones, without duplicating the submitting repo as an
    ExternalRepo.

    The claims ``repository`` matches the subject package's PURL so the
    self-reference check fires correctly.
    """
    # Use the exact owner/repo that appears in the SPDX fixture's PURL so that
    # the submitting_canonical_id check correctly identifies the subject package.
    claims: dict[str, Any] = {
        "repository": "SCF-Public-Goods-Maintenance/pg-atlas-sbom-action",
        "actor": "test-user",
    }
    internal_repo = Repo(
        canonical_id="pkg:github/scf-public-goods-maintenance/INTERNAL-TOOL",
        display_name="internal-tool",
        visibility=Visibility.public,
        latest_version="main",
    )
    db_session.add(internal_repo)
    await db_session.flush()

    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)
    caplog.set_level(logging.WARNING, logger="pg_atlas.ingestion.persist")
    raw = (FIXTURES / "github_dep_graph.spdx.json").read_bytes()
    result = await handle_sbom_submission(db_session, raw, claims)
    assert result.repository == claims["repository"]
    submission = await _submission_for_payload(db_session, raw, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )
    assert (
        "pg_atlas.ingestion.persist",
        logging.WARNING,
        "SBOM for pkg:github/SCF-Public-Goods-Maintenance/pg-atlas-sbom-action references "
        "pkg:github/other-org/some-lib but that Repo vertex has not yet been created",
    ) in caplog.record_tuples

    # Submitting repo → Repo vertex, NOT ExternalRepo
    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = (await db_session.execute(select(Repo).where(Repo.canonical_id == repo_cid))).scalar_one()
    assert (
        await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == repo_cid))
    ).scalar_one_or_none() is None, "Submitting repo must not be created as ExternalRepo"

    # Dependency (actions/checkout) → ExternalRepo
    dep_cid = "pkg:githubactions/actions/checkout"
    dep = (await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == dep_cid))).scalar_one_or_none()
    assert dep is not None and dep.display_name == "actions/checkout"

    # Existing and missing GitHub-namespace dependencies both resolve as expected.
    edges = (await db_session.execute(select(DependsOn).where(DependsOn.in_vertex_id == repo.id))).scalars().all()
    assert len(edges) == 2
    assert {edge.out_vertex_id for edge in edges} == {dep.id, internal_repo.id}


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
@pytest.mark.parametrize(
    ("system", "base_package_name", "base_purl"),
    [
        ("CARGO", "stellar-xdr", "pkg:cargo/stellar-xdr"),
        ("NPM", "@stellar/stellar-sdk", "pkg:npm/%40stellar/stellar-sdk"),
        ("MAVEN", "network.lightsail:stellar-sdk", "pkg:maven/network.lightsail/stellar-sdk"),
        ("PYPI", "stellar-sdk", "pkg:pypi/stellar-sdk"),
    ],
    ids=["cargo", "scoped-npm", "maven", "pypi"],
)
async def test_parse_sbom_links_package_purl_to_repo_release(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
    caplog: pytest.LogCaptureFixture,
    system: str,
    base_package_name: str,
    base_purl: str,
) -> None:
    """SBOM packages with a registered release PURL link to that Repo, not an ExternalRepo."""
    package_version = "1.0.0"
    registered_repo_canonical_id = f"pkg:github/test-org/sbom-release-purl-{system.lower()}"
    registered_repo = Repo(
        canonical_id=registered_repo_canonical_id,
        display_name=f"sbom-release-purl-{system.lower()}",
        visibility=Visibility.public,
        latest_version=package_version,
        repo_url=f"https://github.com/test-org/sbom-release-purl-{system.lower()}",
        releases=[Release(version=package_version, release_date="", purl=base_purl)],
    )
    db_session.add(registered_repo)
    await db_session.commit()
    matching_repo = await find_repo_by_release_purl(base_purl, session=db_session)
    assert matching_repo is not None

    duplicate_repo = Repo(
        canonical_id=f"pkg:github/test-org/sbom-release-purl-duplicate-{system.lower()}",
        display_name=f"sbom-release-purl-duplicate-{system.lower()}",
        visibility=Visibility.public,
        latest_version=package_version,
        releases=[Release(version=package_version, release_date="", purl=base_purl)],
    )
    db_session.add(duplicate_repo)
    await db_session.commit()
    caplog.set_level(logging.WARNING, logger="pg_atlas.procrastinate.upserts")
    caplog.clear()

    sbom_document: dict[str, Any] = json.loads((FIXTURES / "valid.spdx.json").read_bytes())
    sbom_package = next(package for package in sbom_document["packages"] if package["name"] == "requests")
    sbom_package["name"] = base_package_name
    sbom_package["versionInfo"] = package_version
    sbom_package["externalRefs"] = [
        {
            "referenceCategory": "PACKAGE-MANAGER",
            "referenceType": "purl",
            "referenceLocator": f"{base_purl}@{package_version}",
        }
    ]
    raw = json.dumps(sbom_document).encode()
    claims = _unique_claims()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=mocker.AsyncMock())

    await handle_sbom_submission(db_session, raw, claims)
    submission = await _submission_for_payload(db_session, raw, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    assert any(
        record.message == f"find_repo_by_release_purl: multiple Repos match purl={base_purl}, using first"
        for record in caplog.records
    )

    submitting_repo = await db_session.scalar(
        select(Repo).where(Repo.canonical_id == canonical_id_for_github_repo(claims["repository"]))
    )
    assert submitting_repo is not None
    linked_edge = await db_session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == submitting_repo.id,
            DependsOn.out_vertex_id == matching_repo[0],
        )
    )
    assert linked_edge is not None
    assert linked_edge.version_range == package_version
    external_repo = await db_session.scalar(select(ExternalRepo).where(ExternalRepo.canonical_id == base_purl))
    assert external_repo is None, "A package linked to a Repo release must not also be created as an ExternalRepo"


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_duplicate_edges(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    See how `handle_sbom_submission` handles duplicate PURLs within a single SBOM.
    It deduplicates after parsing, maps the described root package onto the
    submitting ``Repo`` vertex, and stores the last seen version identifier on
    the ``depends_on`` edge.
    """
    claims = _unique_claims()
    long_sbom = (FIXTURES / "py-stellar-sdk-a9b110.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)
    result = await handle_sbom_submission(db_session, long_sbom, claims)

    assert result.repository == claims["repository"]
    assert result.package_count == 109
    submission = await _submission_for_payload(db_session, long_sbom, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = await db_session.scalar(select(Repo).where(Repo.canonical_id == repo_cid))
    assert repo, f"The Repo {repo_cid} was not created properly"

    edges = (await db_session.scalars(select(DependsOn).where(DependsOn.in_vertex_id == repo.id))).all()
    assert len(edges) == 105

    dependency_versions = {dep.out_node.canonical_id: dep.version_range for dep in edges}
    assert dependency_versions["pkg:pypi/sphinx"] == "8.2.3"
    assert dependency_versions["pkg:pypi/sphinx-autodoc-typehints"] == "3.4.0"


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_invalid_records_failed_row(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
) -> None:
    """
    An invalid SBOM must create a ``failed`` SbomSubmission row (so the raw
    bytes are retained for triage) and raise ``SpdxValidationError``.
    """
    from pg_atlas.ingestion.spdx import SpdxValidationError

    claims = _unique_claims()
    invalid_sbom = (FIXTURES / "invalid.spdx.json").read_bytes()

    with pytest.raises(SpdxValidationError):
        await handle_sbom_submission(db_session, invalid_sbom, claims)

    content_hash_hex = compute_sbom_semantic_hash(invalid_sbom)
    sub = (
        await db_session.execute(
            select(SbomSubmission)
            .where(SbomSubmission.sbom_content_hash == content_hash_hex)
            .where(SbomSubmission.repository_claim == claims["repository"])
        )
    ).scalar_one()
    assert sub.status == SubmissionStatus.failed
    assert sub.error_detail is not None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_handle_sbom_submission_stores_unwrapped_spdx_artifact(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    New SBOM submissions persist canonical unwrapped SPDX JSON artifacts.

    If the incoming payload is a GitHub API envelope (``{"sbom": {...}}``),
    the stored artifact must contain the inner SPDX document only.
    """

    claims = _unique_claims()
    inner = json.loads((FIXTURES / "github_dep_graph.spdx.json").read_bytes())
    wrapped = json.dumps({"sbom": inner}).encode()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    result = await handle_sbom_submission(db_session, wrapped, claims)

    assert result.repository == claims["repository"]
    submission = await _submission_for_payload(db_session, wrapped, claims)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    stored = await read_artifact(submission.artifact_path)
    stored_json = json.loads(stored)

    assert isinstance(stored_json, dict)
    assert "sbom" not in stored_json
    assert stored_json["spdxVersion"] == "SPDX-2.3"


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_parse_sbom_and_persist_graph_preserves_spdx_relationships(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    SPDX ``DEPENDS_ON`` relationships should persist as graph edges when present.
    """

    claims = {
        "repository": "test-org/test-repo",
        "actor": "test-user",
    }
    raw = (FIXTURES / "graph_relationships.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    await handle_sbom_submission(db_session, raw, claims)
    submission = await _submission_for_payload(db_session, raw, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = (await db_session.execute(select(Repo).where(Repo.canonical_id == repo_cid))).scalar_one()
    dep_a = (await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == "pkg:pypi/dep-a"))).scalar_one()
    dep_b = (await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == "pkg:pypi/dep-b"))).scalar_one()

    repo_edges = (
        (
            await db_session.execute(
                select(DependsOn).where(DependsOn.in_vertex_id == repo.id).order_by(DependsOn.out_vertex_id)
            )
        )
        .scalars()
        .all()
    )
    dep_a_edges = (
        (
            await db_session.execute(
                select(DependsOn).where(DependsOn.in_vertex_id == dep_a.id).order_by(DependsOn.out_vertex_id)
            )
        )
        .scalars()
        .all()
    )

    assert [edge.out_vertex_id for edge in repo_edges] == [dep_a.id]
    assert [edge.out_vertex_id for edge in dep_a_edges] == [dep_b.id]


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_parse_sbom_and_persist_graph_reprocessing_keeps_one_nested_edge(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    Reprocessing the same graph-shaped SPDX keeps one nested ``DependsOn`` row.
    """

    claims = {
        "repository": "test-org/test-repo",
        "actor": "test-user",
    }
    raw = (FIXTURES / "graph_relationships.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    await handle_sbom_submission(db_session, raw, claims)
    submission = await _submission_for_payload(db_session, raw, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    submission.status = SubmissionStatus.pending
    submission.processed_at = None
    await db_session.commit()

    await parse_sbom_and_persist_graph(db_session, submission.id)

    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = (await db_session.execute(select(Repo).where(Repo.canonical_id == repo_cid))).scalar_one()
    dep_a = (await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == "pkg:pypi/dep-a"))).scalar_one()
    dep_b = (await db_session.execute(select(ExternalRepo).where(ExternalRepo.canonical_id == "pkg:pypi/dep-b"))).scalar_one()

    repo_edges = (
        (
            await db_session.execute(
                select(DependsOn).where(DependsOn.in_vertex_id == repo.id).order_by(DependsOn.out_vertex_id)
            )
        )
        .scalars()
        .all()
    )
    dep_a_edges = (
        (
            await db_session.execute(
                select(DependsOn).where(DependsOn.in_vertex_id == dep_a.id).order_by(DependsOn.out_vertex_id)
            )
        )
        .scalars()
        .all()
    )
    nested_edges = (
        (
            await db_session.execute(
                select(DependsOn).where(
                    DependsOn.in_vertex_id == dep_a.id,
                    DependsOn.out_vertex_id == dep_b.id,
                )
            )
        )
        .scalars()
        .all()
    )

    assert [edge.out_vertex_id for edge in repo_edges] == [dep_a.id]
    assert [edge.out_vertex_id for edge in dep_a_edges] == [dep_b.id]
    assert len(nested_edges) == 1


@pytest.mark.skipif(not _DB_AVAILABLE, reason="PG_ATLAS_DATABASE_URL not set")
async def test_parse_sbom_and_persist_graph_falls_back_to_flat_edges_without_relationships(
    db_session: AsyncSession,
    cleanup_db_rows_for_db_tests: None,
    mocker: Any,
) -> None:
    """
    Relationship-free SPDXs keep the submitter-to-packages fallback.
    """

    claims = _unique_claims()
    raw = (FIXTURES / "valid.spdx.json").read_bytes()
    defer_mock = mocker.AsyncMock()
    mocker.patch("pg_atlas.ingestion.persist.defer_sbom_processing", new=defer_mock)

    await handle_sbom_submission(db_session, raw, claims)
    submission = await _submission_for_payload(db_session, raw, claims)
    await parse_sbom_and_persist_graph(db_session, submission.id)
    defer_mock.assert_awaited_once_with(
        claims["repository"],
        expected_status=SubmissionStatus.pending,
    )

    repo_cid = canonical_id_for_github_repo(claims["repository"])
    repo = (await db_session.execute(select(Repo).where(Repo.canonical_id == repo_cid))).scalar_one()
    repo_edges = (await db_session.execute(select(DependsOn).where(DependsOn.in_vertex_id == repo.id))).scalars().all()

    assert len(repo_edges) == 2

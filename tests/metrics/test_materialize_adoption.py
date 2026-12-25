"""
DB-backed tests for project adoption score materialization.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models import Project, Repo
from pg_atlas.db_models.base import ActivityStatus, ProjectType, Visibility
from pg_atlas.metrics.materialize_adoption import AdoptionMaterializationStats, materialize_adoption_scores
from tests.concurrency_helpers import assert_ascending_id_order, spy_bulk_update_id_order
from tests.metrics.conftest import _make_flush_guard


@dataclass(frozen=True)
class SeededAdoptionFixture:
    """
    Hold seeded project IDs for one deterministic adoption test component.
    """

    project_a_id: int
    project_b_id: int
    project_c_id: int
    empty_project_id: int


@dataclass(frozen=True)
class SeededMonorepoDownloadsFixture:
    """
    Hold seeded IDs for monorepo download aggregation tests.
    """

    project_id: int
    repo_id: int


@pytest.fixture
async def rollback_db_session(db_session: AsyncSession) -> AsyncGenerator[AsyncSession, None]:
    """
    Run each adoption materialization test inside a rolled-back transaction.
    """

    transaction = await db_session.begin()
    try:
        yield db_session
    finally:
        if transaction.is_active:
            await transaction.rollback()


async def _seed_adoption_fixture(session: AsyncSession) -> SeededAdoptionFixture:
    """
    Insert deterministic repos and projects for adoption-score materialization.
    """

    suffix = uuid4().hex[:8]

    # Neutralize existing repo adoption signals inside the rollback-only
    # transaction so the percentile pools are deterministic for this test.
    # Materialization now rebuilds downloads from repo_metadata maps, so we
    # also clear repo_metadata to avoid background fixtures re-entering the
    # ranking pools.
    await session.execute(
        update(Repo).values(
            adoption_stars=None,
            adoption_forks=None,
            adoption_downloads=None,
            repo_metadata=None,
        )
    )
    await session.flush()

    project_a = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-a-{suffix}",
        display_name=f"Adoption A {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    project_b = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-b-{suffix}",
        display_name=f"Adoption B {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    project_c = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-c-{suffix}",
        display_name=f"Adoption C {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
        adoption_score=Decimal("99.00"),
    )
    empty_project = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-empty-{suffix}",
        display_name=f"Adoption Empty {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
        adoption_score=Decimal("88.00"),
    )
    session.add_all([project_a, project_b, project_c, empty_project])
    await session.flush()

    session.add_all(
        [
            Repo(
                canonical_id=f"pkg:github/test/adoption-a1-{suffix}",
                display_name=f"adoption-a1-{suffix}",
                visibility=Visibility.public,
                latest_version="1.0.0",
                project_id=project_a.id,
                adoption_stars=10,
                adoption_forks=2,
            ),
            Repo(
                canonical_id=f"pkg:github/test/adoption-a2-{suffix}",
                display_name=f"adoption-a2-{suffix}",
                visibility=Visibility.public,
                latest_version="1.0.0",
                project_id=project_a.id,
                adoption_stars=20,
                adoption_downloads=100,
                repo_metadata={
                    "adoption_downloads_by_purl": {
                        f"pkg:pypi/adoption-a2-{suffix}": 100,
                    }
                },
            ),
            Repo(
                canonical_id=f"pkg:github/test/adoption-b1-{suffix}",
                display_name=f"adoption-b1-{suffix}",
                visibility=Visibility.public,
                latest_version="1.0.0",
                project_id=project_b.id,
                adoption_forks=6,
                adoption_downloads=300,
                repo_metadata={
                    "adoption_downloads_by_purl": {
                        f"pkg:pypi/adoption-b1-{suffix}": 300,
                    }
                },
            ),
            Repo(
                canonical_id=f"pkg:github/test/adoption-c1-{suffix}",
                display_name=f"adoption-c1-{suffix}",
                visibility=Visibility.public,
                latest_version="1.0.0",
                project_id=project_c.id,
            ),
            Repo(
                canonical_id=f"pkg:github/test/adoption-orphan-{suffix}",
                display_name=f"adoption-orphan-{suffix}",
                visibility=Visibility.public,
                latest_version="1.0.0",
                project_id=None,
            ),
        ]
    )
    await session.flush()

    return SeededAdoptionFixture(
        project_a_id=project_a.id,
        project_b_id=project_b.id,
        project_c_id=project_c.id,
        empty_project_id=empty_project.id,
    )


async def _get_project(session: AsyncSession, project_id: int) -> Project:
    """
    Load one Project row and assert it exists.
    """

    project = await session.get(Project, project_id)
    assert project is not None

    return project


async def _seed_monorepo_download_fixture(session: AsyncSession) -> SeededMonorepoDownloadsFixture:
    """
    Insert one repo with per-PURL download metadata for aggregation tests.
    """

    suffix = uuid4().hex[:8]

    project = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-monorepo-{suffix}",
        display_name=f"Adoption Monorepo {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    session.add(project)
    await session.flush()

    repo = Repo(
        canonical_id=f"pkg:github/test/adoption-monorepo-{suffix}",
        display_name=f"adoption-monorepo-{suffix}",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=project.id,
        adoption_downloads=5,
        repo_metadata={
            "adoption_downloads_by_purl": {
                "pkg:pub/foo": 100,
                "pkg:pub/bar": 200,
            }
        },
    )
    session.add(repo)
    await session.flush()

    return SeededMonorepoDownloadsFixture(project_id=project.id, repo_id=repo.id)


async def test_materialize_adoption_scores_persists_project_scores(
    rollback_db_session: AsyncSession,
) -> None:
    """
    Adoption materialization should persist deterministic project aggregates.
    """

    seeded = await _seed_adoption_fixture(rollback_db_session)

    stats = await materialize_adoption_scores(rollback_db_session)
    rollback_db_session.expire_all()

    assert isinstance(stats, AdoptionMaterializationStats)
    assert stats.repos_seen >= 5
    assert stats.repo_composites_computed >= 3
    assert stats.projects_seen >= 2
    assert stats.projects_scored >= 2

    project_a = await _get_project(rollback_db_session, seeded.project_a_id)
    project_b = await _get_project(rollback_db_session, seeded.project_b_id)
    project_c = await _get_project(rollback_db_session, seeded.project_c_id)
    empty_project = await _get_project(rollback_db_session, seeded.empty_project_id)

    assert project_a.adoption_score == Decimal("12.50")
    assert project_b.adoption_score == Decimal("50.00")
    assert project_c.adoption_score is None
    assert empty_project.adoption_score is None


async def test_materialize_adoption_scores_is_idempotent(
    rollback_db_session: AsyncSession,
) -> None:
    """
    Re-running adoption materialization should preserve the same scores.
    """

    seeded = await _seed_adoption_fixture(rollback_db_session)

    await materialize_adoption_scores(rollback_db_session)
    rollback_db_session.expire_all()
    project_a = await _get_project(rollback_db_session, seeded.project_a_id)
    project_b = await _get_project(rollback_db_session, seeded.project_b_id)
    project_c = await _get_project(rollback_db_session, seeded.project_c_id)
    empty_project = await _get_project(rollback_db_session, seeded.empty_project_id)

    assert project_a.adoption_score == Decimal("12.50")
    assert project_b.adoption_score == Decimal("50.00")
    assert project_c.adoption_score is None
    assert empty_project.adoption_score is None

    await materialize_adoption_scores(rollback_db_session)
    rollback_db_session.expire_all()
    project_a = await _get_project(rollback_db_session, seeded.project_a_id)
    project_b = await _get_project(rollback_db_session, seeded.project_b_id)
    project_c = await _get_project(rollback_db_session, seeded.project_c_id)
    empty_project = await _get_project(rollback_db_session, seeded.empty_project_id)

    assert project_a.adoption_score == Decimal("12.50")
    assert project_b.adoption_score == Decimal("50.00")
    assert project_c.adoption_score is None
    assert empty_project.adoption_score is None


async def test_materialize_adoption_scores_updates_repo_downloads_from_metadata(
    rollback_db_session: AsyncSession,
) -> None:
    """
    Materialization should persist summed per-PURL downloads onto Repo rows.
    """

    seeded = await _seed_monorepo_download_fixture(rollback_db_session)

    await materialize_adoption_scores(rollback_db_session)
    rollback_db_session.expire_all()
    repo = await rollback_db_session.get(Repo, seeded.repo_id)
    assert repo is not None
    assert repo.adoption_downloads == 300

    await materialize_adoption_scores(rollback_db_session)
    rollback_db_session.expire_all()
    repo = await rollback_db_session.get(Repo, seeded.repo_id)
    assert repo is not None
    assert repo.adoption_downloads == 300


async def test_materialize_adoption_scores_does_not_use_uow(
    rollback_db_session: AsyncSession, assert_no_uow: Callable[[AsyncSession], None]
) -> None:
    """
    Adoption materialization must use bulk DML only — no ORM UoW dirty-tracking or flush.
    """

    await _seed_adoption_fixture(rollback_db_session)
    await rollback_db_session.flush()
    rollback_db_session.expire_all()

    flush_mock, restore_flush = _make_flush_guard(rollback_db_session)
    try:
        await materialize_adoption_scores(rollback_db_session)
    finally:
        restore_flush()

    flush_mock.assert_not_called()
    assert_no_uow(rollback_db_session)


# ---------------------------------------------------------------------------
# materialize_adoption_scores — bulk-update lock ordering invariant
# ---------------------------------------------------------------------------


async def test_materialize_adoption_scores_updates_rows_in_ascending_id_order(
    rollback_db_session: AsyncSession,
) -> None:
    """
    Two concurrent transactions can only deadlock if they acquire the same
    rows' locks in a different order. Spy on the bound parameters of every
    bulk ``UPDATE`` this materializer issues and assert each table's id
    sequence is non-decreasing — the invariant that rules out an AB-BA
    deadlock between two overlapping runs of this function, or against any
    other writer that also updates Repo/Project rows in ascending id order.

    Project A is created first (lower id) but given the later-inserted (higher
    id) repo; Project B is created second (higher id) but given the
    earlier-inserted (lower id) repo. ``project_updates`` is built by
    iterating repos in ascending repo-id order and inserting each repo's
    project into a dict on first sight — so this layout deterministically
    reproduces a project id sequence out of order, independent of whatever
    else is in the database (a single project/repo pair would trivially pass
    on an otherwise-empty CI database).

    Out of scope: the stale-score ``WHERE ... NOT IN`` UPDATE on ``Project``,
    which has no per-row bound parameters to inspect — its internal row order
    is decided by Postgres and isn't testable this way.
    """

    suffix = uuid4().hex[:8]
    project_a = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-order-a-{suffix}",
        display_name=f"Adoption Order A {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    rollback_db_session.add(project_a)
    await rollback_db_session.flush()

    project_b = Project(
        canonical_id=f"daoip-5:stellar:project:adoption-order-b-{suffix}",
        display_name=f"Adoption Order B {suffix}",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    rollback_db_session.add(project_b)
    await rollback_db_session.flush()
    assert project_a.id < project_b.id

    # repo_for_b gets the lower repo id but belongs to the higher-id project.
    repo_for_b = Repo(
        canonical_id=f"pkg:github/test/adoption-order-b-{suffix}",
        display_name=f"adoption-order-b-{suffix}",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=project_b.id,
        adoption_stars=5,  # a real signal, so the repo gets a composite regardless of background data
    )
    rollback_db_session.add(repo_for_b)
    await rollback_db_session.flush()

    # repo_for_a gets the higher repo id but belongs to the lower-id project.
    repo_for_a = Repo(
        canonical_id=f"pkg:github/test/adoption-order-a-{suffix}",
        display_name=f"adoption-order-a-{suffix}",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=project_a.id,
        adoption_stars=7,
        adoption_downloads=999,  # sentinel: guaranteed to differ from the freshly computed value
    )
    rollback_db_session.add(repo_for_a)
    await rollback_db_session.flush()
    assert repo_for_b.id < repo_for_a.id

    observed = spy_bulk_update_id_order(rollback_db_session, Repo, Project)

    await materialize_adoption_scores(rollback_db_session)

    assert observed["repos"], "expected at least one Repo bulk UPDATE to be observed"
    assert observed["projects"], "expected at least one Project bulk UPDATE to be observed"
    assert_ascending_id_order(observed)

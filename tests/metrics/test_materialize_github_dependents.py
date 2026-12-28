"""
DB integration tests for GitHub dependents graph reconciliation.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.base import EdgeConfidence, SubmissionStatus, Visibility
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.github_dependents_observation import GithubDependentObservation
from pg_atlas.db_models.repo_vertex import Repo
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.metrics.materialize_github_dependents import materialize_github_dependents


async def test_github_materializer_recreates_active_inferred_edge(
    rollback_db_session: AsyncSession,
) -> None:
    session = rollback_db_session
    suffix = uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/source-org/source-{suffix}",
        display_name=f"source-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    dependent = Repo(
        canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        display_name=f"dependent-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    session.add_all([source, dependent])
    await session.flush()

    observation = GithubDependentObservation(
        source_repo_id=source.id,
        dependent_key=f"dependent-org/dependent-{suffix}",
        dependent_canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        observed_owner="dependent-org",
        observed_repo_name=f"dependent-{suffix}",
        dependent_repo_url=f"https://github.com/dependent-org/dependent-{suffix}",
        resolved_repo_id=dependent.id,
    )
    session.add(observation)
    await session.flush()

    await materialize_github_dependents(session)

    edge = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == dependent.id,
            DependsOn.out_vertex_id == source.id,
        )
    )

    assert edge is not None
    assert edge.confidence is EdgeConfidence.inferred_shadow


async def test_github_materializer_suppresses_active_edge_for_processed_root_sbom(
    rollback_db_session: AsyncSession,
) -> None:
    session = rollback_db_session
    suffix = uuid4().hex
    dependent_claim = f"dependent-org/dependent-{suffix}"
    source = Repo(
        canonical_id=f"pkg:github/source-org/source-{suffix}",
        display_name=f"source-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    dependent = Repo(
        canonical_id=f"pkg:github/{dependent_claim}",
        display_name=f"dependent-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    session.add_all([source, dependent])
    await session.flush()

    edge = DependsOn(
        in_vertex_id=dependent.id,
        out_vertex_id=source.id,
        confidence=EdgeConfidence.inferred_shadow,
    )
    observation = GithubDependentObservation(
        source_repo_id=source.id,
        dependent_key=dependent_claim,
        dependent_canonical_id=f"pkg:github/{dependent_claim}",
        observed_owner="dependent-org",
        observed_repo_name=f"dependent-{suffix}",
        dependent_repo_url=f"https://github.com/{dependent_claim}",
        resolved_repo_id=dependent.id,
    )
    submission = SbomSubmission(
        repository_claim=dependent_claim,
        actor_claim="test-user",
        sbom_content_hash=(uuid4().hex * 2)[:64],
        artifact_path=f"sboms/{suffix}.spdx.json",
        status=SubmissionStatus.processed,
    )
    session.add_all([edge, observation, submission])
    await session.flush()

    await materialize_github_dependents(session)

    result = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == dependent.id,
            DependsOn.out_vertex_id == source.id,
        )
    )

    assert result is None


async def test_github_materializer_removes_retired_inferred_edge(
    rollback_db_session: AsyncSession,
) -> None:
    session = rollback_db_session
    suffix = uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/source-org/source-{suffix}",
        display_name=f"source-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    dependent = Repo(
        canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        display_name=f"dependent-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    session.add_all([source, dependent])
    await session.flush()

    edge = DependsOn(
        in_vertex_id=dependent.id,
        out_vertex_id=source.id,
        confidence=EdgeConfidence.inferred_shadow,
    )
    observation = GithubDependentObservation(
        source_repo_id=source.id,
        dependent_key=f"dependent-org/dependent-{suffix}",
        dependent_canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        observed_owner="dependent-org",
        observed_repo_name=f"dependent-{suffix}",
        dependent_repo_url=f"https://github.com/dependent-org/dependent-{suffix}",
        resolved_repo_id=dependent.id,
        retired_at=dt.datetime.now(dt.UTC),
    )
    session.add_all([edge, observation])
    await session.flush()

    stats = await materialize_github_dependents(session)

    result = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == dependent.id,
            DependsOn.out_vertex_id == source.id,
        )
    )

    assert result is None
    assert stats.retired_edges_removed == 1


async def test_github_materializer_does_not_repeat_retired_edge_deletion(
    rollback_db_session: AsyncSession,
) -> None:
    session = rollback_db_session
    suffix = uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/source-org/source-{suffix}",
        display_name=f"source-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    dependent = Repo(
        canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        display_name=f"dependent-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    session.add_all([source, dependent])
    await session.flush()

    observation = GithubDependentObservation(
        source_repo_id=source.id,
        dependent_key=f"dependent-org/dependent-{suffix}",
        dependent_canonical_id=f"pkg:github/dependent-org/dependent-{suffix}",
        observed_owner="dependent-org",
        observed_repo_name=f"dependent-{suffix}",
        dependent_repo_url=f"https://github.com/dependent-org/dependent-{suffix}",
        resolved_repo_id=dependent.id,
        retired_at=dt.datetime.now(dt.UTC),
    )
    edge = DependsOn(
        in_vertex_id=dependent.id,
        out_vertex_id=source.id,
        confidence=EdgeConfidence.inferred_shadow,
    )
    session.add_all([observation, edge])
    await session.flush()

    first = await materialize_github_dependents(session)
    assert first.retired_edges_removed == 1

    session.add(
        DependsOn(
            in_vertex_id=dependent.id,
            out_vertex_id=source.id,
            version_range="^2.0.0",
            confidence=EdgeConfidence.inferred_shadow,
        )
    )
    await session.flush()

    second = await materialize_github_dependents(session)

    result = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == dependent.id,
            DependsOn.out_vertex_id == source.id,
        )
    )

    assert second.retired_edges_removed == 0
    assert result is not None
    assert result.version_range == "^2.0.0"

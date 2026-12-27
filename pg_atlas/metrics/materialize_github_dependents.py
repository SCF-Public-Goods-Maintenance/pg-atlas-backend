"""
Materialize current GitHub dependent observations into the dependency graph.

Active observations for resolved repositories become inferred edges. Complete
listing retirement removes only inferred edges for the retired observations.
Processed root SBOM coverage suppresses inferred edges for the source/dependent
repository through the shared DependsOn upsert guard.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.base import EdgeConfidence
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.github_dependents_observation import GithubDependentObservation
from pg_atlas.db_models.session import get_session_factory
from pg_atlas.ingestion.sbom_coverage import get_root_sbom_coverage
from pg_atlas.instruments.tee import run_with_tee
from pg_atlas.procrastinate.upserts import upsert_depends_on

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GithubDependentsMaterializationStats:
    """
    Summarize one GitHub dependents graph reconciliation pass.
    """

    active_observations_seen: int
    resolved_active_observations: int
    active_edges_created: int
    retired_observations_seen: int
    resolved_retired_observations: int
    retired_edges_removed: int
    duration_seconds: float


async def materialize_github_dependents(session: AsyncSession) -> GithubDependentsMaterializationStats:
    """
    Reconcile resolved GitHub dependent observations with effective graph edges.

    Retired observations are processed first so an observation reactivated later
    in the same pass is restored by the active-observation upsert.
    """
    started_at = time.perf_counter()

    active_observations = (
        (await session.execute(select(GithubDependentObservation).where(GithubDependentObservation.retired_at.is_(None))))
        .scalars()
        .all()
    )
    retired_observations = (
        (await session.execute(select(GithubDependentObservation).where(GithubDependentObservation.retired_at.is_not(None))))
        .scalars()
        .all()
    )

    retired_resolved = [
        observation
        for observation in retired_observations
        if observation.resolved_repo_id is not None and observation.inferred_edge_retired_at is None
    ]
    retired_edges_removed = 0
    for observation in sorted(retired_resolved, key=lambda row: (row.resolved_repo_id or 0, row.source_repo_id)):
        result = await session.execute(
            delete(DependsOn).where(
                DependsOn.in_vertex_id == observation.resolved_repo_id,
                DependsOn.out_vertex_id == observation.source_repo_id,
                DependsOn.confidence == EdgeConfidence.inferred_shadow,
            )
        )
        rowcount = getattr(result, "rowcount", 0)
        retired_edges_removed += rowcount if isinstance(rowcount, int) else 0
        await session.execute(
            update(GithubDependentObservation)
            .where(GithubDependentObservation.id == observation.id)
            .where(GithubDependentObservation.inferred_edge_retired_at.is_(None))
            .values(inferred_edge_retired_at=func.now())
        )

    active_resolved = [observation for observation in active_observations if observation.resolved_repo_id is not None]
    covered_repo_ids = await get_root_sbom_coverage(
        session,
        {observation.resolved_repo_id for observation in active_resolved if observation.resolved_repo_id is not None},
    )

    active_edges_created = 0
    for observation in sorted(
        active_resolved,
        key=lambda row: (row.resolved_repo_id or 0, row.source_repo_id),
    ):
        dependent_repo_id = observation.resolved_repo_id
        if dependent_repo_id is None:
            continue

        if dependent_repo_id in covered_repo_ids:
            await session.execute(
                delete(DependsOn).where(
                    DependsOn.in_vertex_id == dependent_repo_id,
                    DependsOn.out_vertex_id == observation.source_repo_id,
                    DependsOn.confidence == EdgeConfidence.inferred_shadow,
                )
            )
            await session.execute(
                update(GithubDependentObservation)
                .where(GithubDependentObservation.id == observation.id)
                .values(inferred_edge_retired_at=None)
            )
            continue

        if await upsert_depends_on(
            session,
            in_vertex_id=dependent_repo_id,
            out_vertex_id=observation.source_repo_id,
            confidence=EdgeConfidence.inferred_shadow,
            sbom_coverage_checked=True,
        ):
            active_edges_created += 1

        await session.execute(
            update(GithubDependentObservation)
            .where(GithubDependentObservation.id == observation.id)
            .values(inferred_edge_retired_at=None)
        )

    duration_seconds = time.perf_counter() - started_at

    stats = GithubDependentsMaterializationStats(
        active_observations_seen=len(active_observations),
        resolved_active_observations=len(active_resolved),
        active_edges_created=active_edges_created,
        retired_observations_seen=len(retired_observations),
        resolved_retired_observations=len(retired_resolved),
        retired_edges_removed=retired_edges_removed,
        duration_seconds=duration_seconds,
    )

    logger.info(
        "GitHub dependents materialization: "
        f"active_observations_seen={stats.active_observations_seen} "
        f"resolved_active_observations={stats.resolved_active_observations} "
        f"active_edges_created={stats.active_edges_created} "
        f"retired_observations_seen={stats.retired_observations_seen} "
        f"resolved_retired_observations={stats.resolved_retired_observations} "
        f"retired_edges_removed={stats.retired_edges_removed} "
        f"duration_seconds={stats.duration_seconds:.3f}"
    )

    return stats


async def main() -> None:
    """
    Run one GitHub dependents graph reconciliation pass and commit it.
    """
    factory = get_session_factory()
    async with factory() as session:
        await materialize_github_dependents(session)
        await session.commit()


def _build_parser() -> argparse.ArgumentParser:
    """
    Build the CLI parser for GitHub dependents materialization.
    """
    parser = argparse.ArgumentParser(description="Materialize GitHub dependents observations.")
    parser.add_argument(
        "--tee",
        type=Path,
        default=None,
        help="Optional path to mirror stdout/stderr logs while preserving console output.",
    )
    return parser


def entrypoint() -> None:
    """
    Parse CLI arguments and run the materialization pass.
    """
    args = _build_parser().parse_args()

    def _run() -> None:
        asyncio.run(main())

    run_with_tee(args.tee, _run)


if __name__ == "__main__":
    entrypoint()

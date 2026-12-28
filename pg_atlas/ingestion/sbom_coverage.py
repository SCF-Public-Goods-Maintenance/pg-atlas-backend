"""
Shared root-SBOM coverage lookups.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from collections.abc import Collection

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.base import SubmissionStatus
from pg_atlas.db_models.repo_vertex import Repo
from pg_atlas.db_models.sbom_submission import SbomSubmission


async def get_root_sbom_coverage(session: AsyncSession, repo_ids: Collection[int]) -> set[int]:
    """
    Return repository IDs that have at least one processed root SBOM.

    Submission state is the only applicability signal; submitted_at and
    processed_at do not affect coverage. Repository matching is case-insensitive.
    """
    if not repo_ids:
        return set()

    repo_rows_result = await session.execute(select(Repo.id, Repo.canonical_id).where(Repo.id.in_(sorted(set(repo_ids)))))
    repo_rows_raw = repo_rows_result.all()
    if not isinstance(repo_rows_raw, (list, tuple)):
        return set()

    if not repo_rows_raw:
        return set()

    claims_by_repo: dict[int, str] = {}
    claims_to_query: set[str] = set()
    for repo_id, canonical_id in repo_rows_raw:
        prefix = "pkg:github/"
        if not canonical_id.lower().startswith(prefix):
            continue

        claim = canonical_id[len(prefix) :]
        claims_by_repo[repo_id] = claim.lower()
        claims_to_query.add(claim.lower())

    if not claims_to_query:
        return set()

    processed_claims = (
        await session.scalars(
            select(SbomSubmission.repository_claim)
            .where(SbomSubmission.status == SubmissionStatus.processed)
            .where(func.lower(SbomSubmission.repository_claim).in_(sorted(claims_to_query)))
        )
    ).all()

    covered_claims = {claim.lower() for claim in processed_claims}

    return {repo_id for repo_id, claim in claims_by_repo.items() if claim in covered_claims}

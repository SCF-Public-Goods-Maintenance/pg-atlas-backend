"""
Seed script - defer SBOM submissions for reprocessing.

Usage::

    uv run python -m pg_atlas.procrastinate.seed_reprocess_sboms
    uv run python -m pg_atlas.procrastinate.seed_reprocess_sboms 42 43
    uv run python -m pg_atlas.procrastinate.seed_reprocess_sboms --expected-status processed 239 295

With no submission ids, this script targets the most recent failed submissions
that match known recoverable error details. With explicit submission ids, it
defers only those matching submissions. Matching rows are re-enqueued to the SBOM
queue without mutating their stored status.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import argparse
import asyncio
import logging

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import distinct_on

from pg_atlas.db_models.base import SubmissionStatus
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.db_models.session import get_session_factory
from pg_atlas.ingestion.queue import defer_sbom_processing
from pg_atlas.procrastinate.app import mark_stalled_jobs_failed

_LATEST_FAILED_REPO_LIMIT = 5
_ERROR_FILTER: tuple[str, ...] = ("No such file or directory",)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def seed_reprocess_failed_sboms(limit: int = _LATEST_FAILED_REPO_LIMIT) -> None:
    """
    Defer reprocessing tasks for repositories whose latest submission is failed.

    Rows are first reduced to one latest submission per repository, then filtered
    to failed status and configured recoverable error tokens.
    """

    stalled_marked = await mark_stalled_jobs_failed(queue_name="sbom")
    if stalled_marked > 0:
        logger.warning(f"Marked {stalled_marked} stalled jobs as failed in queue sbom")

    factory = get_session_factory()
    async with factory() as session:
        stmt = (
            select(SbomSubmission)
            .ext(distinct_on(SbomSubmission.repository_claim))
            .order_by(
                SbomSubmission.repository_claim.asc(),
                SbomSubmission.submitted_at.desc(),
                SbomSubmission.id.desc(),
            )
        )
        submission_rows = (await session.execute(stmt)).scalars().all()

    selected_rows = [
        submission
        for submission in submission_rows
        if submission.status is SubmissionStatus.failed
        and submission.error_detail is not None
        and any(token in submission.error_detail for token in _ERROR_FILTER)
    ]
    selected_rows.sort(
        key=lambda submission: (
            submission.submitted_at,
            submission.id,
        ),
        reverse=True,
    )
    selected_rows = selected_rows[:limit]

    deferred = 0
    for submission in selected_rows:
        enqueued = await defer_sbom_processing(
            repository_claim=submission.repository_claim,
            expected_status=SubmissionStatus.failed,
        )
        if enqueued:
            deferred += 1

    logger.info(
        "seed_reprocess_failed_sboms completed: "
        f"selected={len(selected_rows)} deferred={deferred} "
        f"status={SubmissionStatus.failed.value}"
    )


async def seed_reprocess_sboms_by_repository(
    repositories: list[str],
    expected_status: SubmissionStatus = SubmissionStatus.failed,
) -> None:
    """
    Defer reprocessing tasks for explicitly provided repository claims.

    Args:
        repositories: Repository claims to reprocess.
        expected_status: Status the latest submission for each repository must
            have when the task runs.
    """

    if not repositories:
        logger.info("No SBOM repository claims provided")
        return

    stalled_marked = await mark_stalled_jobs_failed(queue_name="sbom")
    if stalled_marked > 0:
        logger.warning(f"Marked {stalled_marked} stalled jobs as failed in queue sbom")

    deferred = 0
    selected = 0
    factory = get_session_factory()
    for repository_claim in repositories:
        async with factory() as session:
            latest_submission = await session.scalar(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == repository_claim)
                .order_by(
                    SbomSubmission.submitted_at.desc(),
                    SbomSubmission.id.desc(),
                )
                .limit(1)
            )

        if latest_submission is None:
            logger.error(f"No SBOM submission found for repository_claim={repository_claim}")
            continue

        if latest_submission.status is not expected_status:
            logger.warning(
                f"Latest SBOM submission status mismatch: "
                f"repository_claim={repository_claim} submission_id={latest_submission.id} "
                f"status={latest_submission.status.value} expected_status={expected_status.value}"
            )
            continue

        selected += 1
        enqueued = await defer_sbom_processing(
            repository_claim=repository_claim,
            expected_status=expected_status,
        )
        if enqueued:
            deferred += 1

    logger.info(
        "seed_reprocess_sboms_by_repository completed: "
        f"requested={len(repositories)} selected={selected} deferred={deferred} "
        f"status={expected_status.value}"
    )


def _parse_args() -> argparse.Namespace:
    """Parse mutually exclusive repository reprocessing modes."""

    parser = argparse.ArgumentParser(description="Defer SBOM submissions for reprocessing")
    parser.add_argument(
        "repositories",
        nargs="*",
        help="Repository claims to reprocess; omit to seed latest failed repositories",
    )
    parser.add_argument(
        "--expected-status",
        type=SubmissionStatus,
        choices=[SubmissionStatus.failed, SubmissionStatus.processed],
        default=SubmissionStatus.failed,
        help="Submission status required by the worker (default: failed)",
    )
    parser.add_argument(
        "--latest-failed",
        type=int,
        default=_LATEST_FAILED_REPO_LIMIT,
        help="Number of repositories with latest failed submissions to seed (default: 5)",
    )

    args = parser.parse_args()
    if args.latest_failed < 1:
        parser.error("--latest-failed must be at least 1")
    if args.repositories and args.latest_failed != _LATEST_FAILED_REPO_LIMIT:
        parser.error("--latest-failed may only be used without repository arguments")
    if not args.repositories and args.expected_status is SubmissionStatus.processed:
        parser.error("--expected-status may only be 'processed' when repository arguments are provided")

    return args


if __name__ == "__main__":
    args = _parse_args()
    if args.repositories:
        asyncio.run(
            seed_reprocess_sboms_by_repository(
                repositories=args.repositories,
                expected_status=args.expected_status,
            )
        )
    else:
        asyncio.run(seed_reprocess_failed_sboms(limit=args.latest_failed))

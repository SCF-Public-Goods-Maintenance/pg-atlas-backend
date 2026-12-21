"""
Async queue handoff for SBOM post-validation processing.

The request path validates SPDX submissions synchronously, then defers the
heavy repo / dependency persistence work to Procrastinate. This module is the
thin boundary between ingestion and the background worker system.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import logging

from pg_atlas.db_models.base import SubmissionStatus

logger = logging.getLogger(__name__)


async def defer_sbom_processing(
    repository_claim: str,
    expected_status: SubmissionStatus = SubmissionStatus.pending,
) -> bool:
    """
    Defer repository-level background processing for one SBOM backlog.

    The task argument is the OIDC repository claim, not a submission ID. The
    worker selects the latest submission matching ``expected_status`` and
    repairs missed pending supersession before processing normal backlog work.

    Args:
        repository_claim: The OIDC repository claim for the submission.
        expected_status: Submission status the worker must require before
            processing this row.

    Returns:
        ``True`` when a new task was enqueued, ``False`` when an equivalent
        lock-matching task is already queued.
    """

    from pg_atlas.procrastinate.app import app
    from pg_atlas.procrastinate.tasks import defer_with_lock, process_sbom_submission

    at_most_one_lock = f"sbom:{repository_claim}"

    async with app.open_async():
        enqueued = await defer_with_lock(
            process_sbom_submission,
            queueing_lock=at_most_one_lock,
            lock=at_most_one_lock,
            repository_claim=repository_claim,
            expected_status=expected_status.value,
        )

    if enqueued:
        logger.info(
            f"Deferred SBOM processing job: repository_claim={repository_claim} expected_status={expected_status.value}"
        )
    else:
        logger.info(
            "Skipping duplicate SBOM defer request: "
            f"repository_claim={repository_claim} expected_status={expected_status.value}"
        )

    return enqueued

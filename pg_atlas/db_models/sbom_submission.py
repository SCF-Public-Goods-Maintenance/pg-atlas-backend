"""
SbomSubmission audit/deduplication table.

Every SBOM submission creates a row in this table regardless of whether downstream
processing is triggered.  The ``content_hash`` (SHA-256 of the raw SBOM bytes) enables
deduplication: if the same hash has already been processed successfully, no re-processing
is needed.  The ``repository`` and ``actor`` OIDC claims are retained for auditability.

Raw SBOM bytes are stored out-of-band (see ``pg_atlas.storage.artifacts``) and referenced
via ``artifact_path``.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt

from sqlalchemy import CheckConstraint, DateTime, Enum, ForeignKeyConstraint, Index, Integer, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from pg_atlas.db_models.base import PgBase, SubmissionStatus, content_hash, enum_values, intpk


class SbomSubmission(PgBase):
    """
    Audit record for a single SBOM submission event.

    One row per submission attempt. The ``content_hash`` field stores the SHA-256
    digest of the raw SBOM payload (as stored bytes → BYTEA in PostgreSQL, hex string
    in Python via ``HexBinary``).

    A submission can be pending, processed, failed, or skipped. Skipped rows retain
    their artifact audit fields but have no replacement processing or graph
    mutation. ``replaced_by_submission_id`` is non-null for superseded and
    identifiable duplicate submissions, and null for redirects and ambiguous
    historical duplicates.
    """

    __tablename__ = "sbom_submissions"
    __table_args__ = (
        UniqueConstraint("id", "repository_claim", name="uq_sbom_submissions_id_repository_claim"),
        ForeignKeyConstraint(
            ["replaced_by_submission_id", "repository_claim"],
            ["sbom_submissions.id", "sbom_submissions.repository_claim"],
            name="fk_sbom_submissions_replaced_by_same_repository",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "replaced_by_submission_id IS NULL OR replaced_by_submission_id <> id",
            name="ck_sbom_submissions_replaced_by_not_self",
        ),
    )

    # --- identity ---
    id: Mapped[intpk] = mapped_column(init=False)

    # --- OIDC provenance (from verified GitHub OIDC token claims) ---
    #: ``repository`` claim: ``owner/repo`` string identifying the submitting repo.
    repository_claim: Mapped[str] = mapped_column(String(256))
    #: ``actor`` claim: GitHub username that triggered the workflow.
    actor_claim: Mapped[str] = mapped_column(String(128))

    # --- content ---
    #: SHA-256 digest of the raw submitted SBOM bytes.
    sbom_content_hash: Mapped[content_hash]

    #: Path or reference identifying the raw artifact in the backing store.
    #: For local dev: a relative filesystem path under the configured artifact store root.
    #: For production: an IPFS CID obtained through Filebase.
    artifact_path: Mapped[str] = mapped_column(String(1024))

    # --- processing state ---
    status: Mapped[SubmissionStatus] = mapped_column(
        Enum(SubmissionStatus, name="submission_status", values_callable=enum_values),
        default=SubmissionStatus.pending,
    )
    #: Human-readable detail for ``failed`` submissions (validation error, parse error, etc.)
    error_detail: Mapped[str | None] = mapped_column(String(4096), default=None)
    #: Nullable reference to the submission that replaced or originated this audit row.
    replaced_by_submission_id: Mapped[int | None] = mapped_column(
        Integer,
        default=None,
    )

    # --- audit timestamps (UTC) ---
    submitted_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        init=False,
    )
    processed_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True),
        default=None,
        init=False,
    )


# Indexes for common deduplication and audit queries.
idx_sbom_hash = Index("ix_sbom_submissions_content_hash", SbomSubmission.sbom_content_hash)
idx_sbom_repo_claim_lower = Index(
    "ix_sbom_submissions_repository_claim_lower",
    func.lower(SbomSubmission.repository_claim),
)
idx_sbom_repo_submitted = Index(
    "ix_sbom_submissions_repository_submitted",
    SbomSubmission.repository_claim,
    SbomSubmission.submitted_at,
    SbomSubmission.id,
)
idx_sbom_repo_hash = Index(
    "ix_sbom_submissions_repository_hash",
    SbomSubmission.repository_claim,
    SbomSubmission.sbom_content_hash,
)

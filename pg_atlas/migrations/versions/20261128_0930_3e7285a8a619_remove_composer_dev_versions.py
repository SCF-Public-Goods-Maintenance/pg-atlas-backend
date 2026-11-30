"""data: remove Composer dev versions from release lists

Revision ID: 3e7285a8a619
Revises: f19c7e1a2001
Create Date: 2026-11-28 09:30:17.938242+00:00

"""

import logging
from typing import Sequence, Union

import msgspec
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "3e7285a8a619"
down_revision: Union[str, Sequence[str], None] = "f19c7e1a2001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

logger = logging.getLogger("alembic.runtime.migration")

# length of the `YYYY-MM-DDTHH:MM:SS` prefix of `release_date` that orders a release list
_DATETIME_PREFIX_LENGTH = 19


def _string(release: dict[str, object], key: str) -> str:
    """Return a string field of a release dict, or an empty string."""
    value = release.get(key)

    return value if isinstance(value, str) else ""


def _without_dev_versions(releases: list[object]) -> list[object]:
    """Remove Composer dev versions (``dev-*`` or ``*-dev``) from one release list; a list without one is returned as is."""
    retained: list[tuple[object, dict[str, object]]] = []
    first_branches: dict[str, dict[str, object]] = {}
    for release in releases:
        try:
            fields = msgspec.convert(release, type=dict[str, object])
        except msgspec.ValidationError:
            # a malformed entry has no fields; it stays in the list as a date-less entry
            fields = {}

        purl = _string(fields, "purl")
        version = _string(fields, "version")
        # purl types are case-insensitive
        is_composer = purl.startswith("pkg:") and purl.removeprefix("pkg:").split("/", 1)[0].lower() == "composer"
        if is_composer and (version.startswith("dev-") or version.endswith("-dev")):
            first_branches.setdefault(purl, fields)
        else:
            retained.append((release, fields))

    # a row without a Composer branch stays as stored, whatever its order
    if not first_branches:
        return releases

    retained_purls = {_string(fields, "purl") for _, fields in retained}
    for purl, branch in first_branches.items():
        if purl not in retained_purls:
            # one entry stays, so that the package still resolves to its repository through the purl; the empty
            # date makes it no release, so the release cadence skips it
            identity = {**branch, "release_date": ""}
            retained.append((identity, identity))

    # `merge_releases` order: newest datetime prefix first, ties in stored order, so date-less entries come last
    retained.sort(key=lambda entry: _string(entry[1], "release_date")[:_DATETIME_PREFIX_LENGTH], reverse=True)

    return [release for release, _ in retained]


def _clean_release_table(bind: sa.Connection, table_name: str) -> tuple[int, int]:
    """Remove Composer dev versions from one concrete release table."""
    table = sa.table(
        table_name,
        sa.column("id", sa.Integer()),
        sa.column("releases", postgresql.JSONB()),
    )
    # ascending ids: the lock order for bulk updates of repos and external_repos
    rows = bind.execute(sa.select(table.c.id, table.c.releases).where(table.c.releases.is_not(None)).order_by(table.c.id))
    updated_rows = 0
    removed_releases = 0

    for row in rows:
        try:
            releases = msgspec.convert(row.releases, type=list[object])
        except msgspec.ValidationError:
            continue

        cleaned = _without_dev_versions(releases)
        # unchanged: no Composer branch, or only the identity entries an earlier run left in order
        if cleaned == releases:
            continue

        # `latest_version` stays as stored: the Composer entries of the release list do not determine it
        bind.execute(table.update().where(table.c.id == row.id).values(releases=cleaned))
        updated_rows += 1
        removed_releases += len(releases) - len(cleaned)

    return updated_rows, removed_releases


def upgrade() -> None:
    """Remove Composer dev versions from Repo and ExternalRepo release lists."""
    bind = op.get_bind()
    updated_rows = 0
    removed_releases = 0

    for table_name in ("repos", "external_repos"):
        table_updated_rows, table_removed_releases = _clean_release_table(bind, table_name)
        updated_rows += table_updated_rows
        removed_releases += table_removed_releases

    logger.info(f"Composer dev-version cleanup updated_rows={updated_rows} removed_releases={removed_releases}")


def downgrade() -> None:
    """Irreversible release-data cleanup."""
    pass

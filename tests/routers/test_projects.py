"""
Tests for /projects endpoints.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import Request
from httpx2 import AsyncClient

from pg_atlas.db_models.session import maybe_db_session
from pg_atlas.main import app

# ---------------------------------------------------------------------------
# No-DB tests (always run)
# ---------------------------------------------------------------------------


async def test_projects_db_unavailable_returns_503(no_db_client: AsyncClient) -> None:
    """All project endpoints return 503 when no database is configured."""

    for path in ["/projects", "/projects/foo", "/projects/foo/repos", "/projects/foo/contributors"]:
        resp = await no_db_client.get(path)
        assert resp.status_code == 503, f"{path} should return 503"


@pytest.mark.parametrize(
    "suffix",
    ["", "/repos", "/contributors", "/depends-on", "/has-dependents"],
    ids=["detail", "repos", "contributors", "depends-on", "has-dependents"],
)
async def test_project_routes_accept_canonical_id_with_slash(no_db_client: AsyncClient, suffix: str) -> None:
    """Each project route receives the complete canonical id when it contains a slash."""

    async def _no_db_checking_canonical_id(request: Request) -> None:
        """Check the routed canonical id, then report no database."""

        assert request.path_params["canonical_id"] == "daoip-5:scf:project:greep_pos/_greep_pay"

    app.dependency_overrides[maybe_db_session] = _no_db_checking_canonical_id
    resp = await no_db_client.get(f"/projects/daoip-5:scf:project:greep_pos%2F_greep_pay{suffix}")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# DB integration tests (skipped without database)
# ---------------------------------------------------------------------------


async def test_list_projects_pagination(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects returns paginated results."""

    client, _ = seeded_client
    resp = await client.get("/projects", params={"limit": 1, "offset": 0})
    assert resp.status_code == 200

    data = resp.json()
    assert len(data["items"]) == 1
    assert data["total"] >= 2
    assert data["limit"] == 1
    assert data["offset"] == 0


async def test_list_projects_filter_by_type(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?project_type=scf-project filters correctly."""

    client, _ = seeded_client
    resp = await client.get("/projects", params={"project_type": "scf-project"})
    assert resp.status_code == 200

    data = resp.json()
    for item in data["items"]:
        assert item["project_type"] == "scf-project"


async def test_list_projects_filter_by_activity_status(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?activity_status=live returns only live projects."""

    client, _ = seeded_client
    resp = await client.get("/projects", params={"activity_status": "live"})
    assert resp.status_code == 200

    data = resp.json()
    for item in data["items"]:
        assert item["activity_status"] == "live"


async def test_list_projects_search(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?search=alpha finds the Alpha project."""

    client, _ = seeded_client
    resp = await client.get("/projects", params={"search": "Alpha"})
    assert resp.status_code == 200

    data = resp.json()
    assert data["total"] >= 1
    names = [item["display_name"] for item in data["items"]]
    assert any("Alpha" in n for n in names)


async def test_list_projects_ordered_by_canonical_id(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects returns items in a consistent order (DB collation)."""

    client, seed = seeded_client

    # Search for seeded projects to confirm they exist.
    a_id = seed["project_a"].canonical_id
    resp_a = await client.get("/projects", params={"search": seed["project_a"].display_name})
    assert resp_a.status_code == 200
    assert any(p["canonical_id"] == a_id for p in resp_a.json()["items"])

    # Request a full page and verify no duplicate IDs (deterministic pagination).
    resp = await client.get("/projects", params={"limit": 50})
    assert resp.status_code == 200

    data = resp.json()
    ids = [item["canonical_id"] for item in data["items"]]
    assert len(ids) == len(set(ids))


async def test_get_project_detail_includes_metadata(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects/{canonical_id} includes validated metadata."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}")
    assert resp.status_code == 200

    data = resp.json()
    assert data["canonical_id"] == cid
    assert "metadata" in data
    meta = data["metadata"]
    assert isinstance(meta["scf_submissions"], list)
    assert len(meta["scf_submissions"]) == 1
    assert meta["scf_submissions"][0]["round"] == "SCF-1"
    assert meta["description"] == "Test alpha project"
    assert meta["first_released"] == "April 2026"
    assert meta["maintainers"] == [
        {
            "github_login": "alpha-maintainer",
            "evidence": [
                {
                    "source": "project_page",
                    "path": "docs/projects/alpha.md",
                    "commit_sha": "4" * 40,
                }
            ],
        },
        {
            "github_login": "stroopies-maintainer",
            "evidence": [
                {
                    "source": "stroopies",
                    "token_id": 1,
                    "ledger": 65680233,
                }
            ],
        },
    ]
    assert data["active_contributors_30d"] == 1
    assert data["active_contributors_90d"] == 2


async def test_get_project_detail_serializes_adoption_score_as_json_number(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    GET /projects/{canonical_id} should expose adoption_score as a JSON number.
    """

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}")
    assert resp.status_code == 200

    data = resp.json()
    assert isinstance(data["adoption_score"], float)
    assert data["adoption_score"] == 12.5


async def test_get_project_detail_normalizes_metadata(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Project without metadata gets empty defaults via ProjectMetadata."""

    client, seed = seeded_client
    cid = seed["project_b"].canonical_id
    resp = await client.get(f"/projects/{cid}")
    assert resp.status_code == 200

    meta = resp.json()["metadata"]
    assert meta["scf_submissions"] == []
    assert meta["description"] is None
    assert meta["first_released"] is None
    assert meta["maintainers"] is None


async def test_get_project_detail_no_contributions_returns_zero_activity(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Project detail returns zero active contributor counts for projects with no contribution edges."""

    client, seed = seeded_client
    cid = seed["project_b"].canonical_id
    resp = await client.get(f"/projects/{cid}")
    assert resp.status_code == 200

    data = resp.json()
    assert data["active_contributors_30d"] == 0
    assert data["active_contributors_90d"] == 0


async def test_get_project_detail_uses_global_max_date_as_activity_anchor(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Project detail uses global max commit date as the rolling-window anchor, not request time."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}")
    assert resp.status_code == 200

    data = resp.json()
    assert data["active_contributors_30d"] == 1
    assert data["active_contributors_90d"] == 2


async def test_get_project_not_found_with_db(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects/{canonical_id} returns 404 for unknown ID."""

    client, _ = seeded_client
    resp = await client.get("/projects/nonexistent:project")
    assert resp.status_code == 404


async def test_get_project_repos(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects/{canonical_id}/repos returns the project's repos."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/repos")
    assert resp.status_code == 200

    data = resp.json()
    assert data["total"] >= 2
    repo_ids = {item["canonical_id"] for item in data["items"]}
    assert seed["repo_a1"].canonical_id in repo_ids
    assert seed["repo_a2"].canonical_id in repo_ids


async def test_get_project_contributors(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects/{canonical_id}/contributors returns deduplicated contributor totals."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/contributors")
    assert resp.status_code == 200

    body = resp.json()
    assert body["total"] >= 1
    contributor = body["items"][0]
    assert contributor["total_commits_in_project"] >= 1


async def test_get_project_contributors_search(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects/{canonical_id}/contributors?search filters by contributor name."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/contributors", params={"search": "Test Contributor"})
    assert resp.status_code == 200

    body = resp.json()
    assert body["total"] >= 1
    assert all("Test Contributor" in item["name"] for item in body["items"])


async def test_get_project_depends_on(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    GET /projects/{canonical_id}/depends-on returns collapsed project-level deps.

    Alpha's repo_a1 depends on Beta's repo_b1 → Alpha depends on Beta.
    """
    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/depends-on")
    assert resp.status_code == 200

    data = resp.json()
    assert len(data) >= 1
    target_ids = [d["project"]["canonical_id"] for d in data]
    assert seed["project_b"].canonical_id in target_ids


async def test_get_project_has_dependents(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    GET /projects/{canonical_id}/has-dependents for Alpha should include Beta.

    Beta's repo_b1 depends on Alpha's repo_a2 → Beta depends on Alpha.
    """
    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/has-dependents")
    assert resp.status_code == 200

    data = resp.json()
    assert len(data) >= 1
    source_ids = [d["project"]["canonical_id"] for d in data]
    assert seed["project_b"].canonical_id in source_ids


async def test_project_depends_on_excludes_self_refs(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Project-level deps exclude edges where both repos belong to the same project."""

    client, seed = seeded_client
    cid = seed["project_a"].canonical_id
    resp = await client.get(f"/projects/{cid}/depends-on")
    assert resp.status_code == 200

    for dep in resp.json():
        assert dep["project"]["canonical_id"] != cid


# ---------------------------------------------------------------------------
# Sort tests
# ---------------------------------------------------------------------------


async def test_list_projects_sort_by_display_name(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?sort=display_name:asc returns items in alphabetical order."""

    client, seed = seeded_client
    tag = seed["project_a"].canonical_id.split("-")[-1]
    resp = await client.get("/projects", params={"sort": "display_name:asc", "search": tag})
    assert resp.status_code == 200

    data = resp.json()
    names = [item["display_name"] for item in data["items"]]
    assert names == sorted(names)


async def test_list_projects_sort_desc(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?sort=criticality_score:desc puts higher scores first."""

    client, seed = seeded_client
    tag = seed["project_a"].canonical_id.split("-")[-1]
    resp = await client.get("/projects", params={"sort": "criticality_score:desc", "search": tag})
    assert resp.status_code == 200

    data = resp.json()
    scores = [item["criticality_score"] for item in data["items"] if item["criticality_score"] is not None]
    assert scores == sorted(scores, reverse=True)


async def test_list_projects_sort_invalid_field_returns_422(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?sort=nonexistent_field:asc returns 422."""

    client, _ = seeded_client
    resp = await client.get("/projects", params={"sort": "nonexistent_field:asc"})
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"] == ["query", "sort"]


# ---------------------------------------------------------------------------
# Category filter tests
# ---------------------------------------------------------------------------


async def test_list_projects_filter_by_category(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """GET /projects?category=infrastructure returns only matching projects."""

    client, seed = seeded_client
    resp = await client.get("/projects", params={"category": "infrastructure"})
    assert resp.status_code == 200

    data = resp.json()
    assert data["total"] >= 1
    for item in data["items"]:
        assert item["category"] == "infrastructure"

    # Alpha is infrastructure, Beta is defi.
    cids = [item["canonical_id"] for item in data["items"]]
    assert seed["project_a"].canonical_id in cids
    assert seed["project_b"].canonical_id not in cids

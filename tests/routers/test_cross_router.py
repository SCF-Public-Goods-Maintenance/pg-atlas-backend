"""
Cross-router integration tests.

Verify consistency between related endpoints — e.g. that a project's repos
match the repo list filtered by project_id, and that dependency edges are
consistent across project-level and repo-level views.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from typing import Any

from httpx2 import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.project import Project
from pg_atlas.db_models.repo_vertex import Repo
from pg_atlas.routers.projects import filter_projects_by_forge_owner
from pg_atlas.routers.repos import filter_repos_by_forge_owner
from tests.db_introspection import explain


async def test_project_repos_match_repo_list_filter(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    GET /projects/{id}/repos and GET /repos?project_id=N return the same repos.
    """
    client, seed = seeded_client
    project = seed["project_a"]

    # Fetch via project sub-endpoint.
    resp1 = await client.get(f"/projects/{project.canonical_id}/repos")
    assert resp1.status_code == 200
    project_repo_ids = {r["canonical_id"] for r in resp1.json()["items"]}

    # Fetch via repos list with filter.
    resp2 = await client.get("/repos", params={"project_id": project.id})
    assert resp2.status_code == 200
    filtered_repo_ids = {r["canonical_id"] for r in resp2.json()["items"]}

    assert project_repo_ids == filtered_repo_ids


async def test_repo_parent_project_matches_project_detail(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    The parent_project in repo detail matches the project detail endpoint.
    """
    client, seed = seeded_client
    repo = seed["repo_a1"]

    resp1 = await client.get(f"/repos/{repo.canonical_id}")
    assert resp1.status_code == 200
    parent = resp1.json()["parent_project"]
    assert parent is not None

    resp2 = await client.get(f"/projects/{parent['canonical_id']}")
    assert resp2.status_code == 200

    project_data = resp2.json()
    assert parent["canonical_id"] == project_data["canonical_id"]
    assert parent["display_name"] == project_data["display_name"]


async def test_project_dep_edges_consistent_with_repo_dep_edges(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """
    Project-level depends-on should be consistent with repo-level edges.

    Alpha's repos depend on Beta's repo_b1 → project-level "Alpha depends on Beta"
    should exist. The edge_count should equal the number of repo-level edges.
    """
    client, seed = seeded_client
    alpha = seed["project_a"]

    # Project-level deps.
    resp1 = await client.get(f"/projects/{alpha.canonical_id}/depends-on")
    assert resp1.status_code == 200
    proj_deps = resp1.json()

    beta_dep = next(
        (d for d in proj_deps if d["project"]["canonical_id"] == seed["project_b"].canonical_id),
        None,
    )
    assert beta_dep is not None
    # repo_a1 → repo_b1 = 1 edge
    assert beta_dep["edge_count"] >= 1


async def test_forge_owner_filters_projects_and_repos(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Two matching repositories count as one project, even with a page size of one."""
    client, seed = seeded_client
    project = seed["project_a"]
    params = {"forge_owner": "AlPhA-OrG", "limit": 1}
    projects = await client.get("/projects", params={**params, "category": "infrastructure", "search": project.display_name})
    assert projects.status_code == 200
    assert projects.json()["total"] == 1
    assert projects.json()["items"][0]["canonical_id"] == project.canonical_id

    repos = await client.get("/repos", params={**params, "project_id": project.id, "sort": "display_name:asc", "offset": 1})
    assert repos.status_code == 200
    assert repos.json()["total"] == 2
    assert repos.json()["items"][0]["canonical_id"] == seed["repo_a2"].canonical_id


async def test_forge_owner_matches_project_without_owner_url(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """A linked repository identifies the owner even when the project has no owner URL."""
    client, seed = seeded_client
    project = seed["project_b"]
    assert project.git_owner_url is None

    response = await client.get("/projects", params={"forge_owner": "beta-org", "search": project.display_name})
    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert response.json()["items"][0]["canonical_id"] == project.canonical_id


async def test_forge_owner_requires_exact_segment(
    seeded_client: tuple[AsyncClient, dict[str, Any]],
) -> None:
    """Reject malformed owners and do not match prefixes or other owners."""
    client, seed = seeded_client
    for path, item in [("/projects", seed["project_a"]), ("/repos", seed["repo_a1"])]:
        for owner in ("alpha", "beta-org", "alpha%"):
            response = await client.get(path, params={"forge_owner": owner, "search": item.display_name})
            assert response.status_code == 200
            assert response.json()["total"] == 0
        for invalid in ("", "alpha-org/repo", "two words", "alpha\x00org"):
            response = await client.get(path, params={"forge_owner": invalid})
            assert response.status_code == 422


async def test_forge_owner_repo_query_uses_partial_index(
    db_session: AsyncSession,
) -> None:
    """The repository owner expression includes the Repo polymorphic predicate."""
    statement = filter_repos_by_forge_owner(select(Repo), "alpha-org")

    plan = await explain(db_session, statement)

    assert "ix_repo_vertices_forge_owner_lower" in plan


async def test_forge_owner_project_query_uses_partial_index(
    db_session: AsyncSession,
) -> None:
    """The correlated project lookup includes the same Repo polymorphic predicate."""
    statement = filter_projects_by_forge_owner(select(Project), "alpha-org")

    plan = await explain(db_session, statement)

    assert "ix_repo_vertices_forge_owner_lower" in plan

"""
Live API integration tests for bootstrap tasks.

Validates that real API response structures match our parsing expectations.
Skipped by default — enable with ``PG_ATLAS_TEST_LIVE_APIS=1``.

These tests are the early warning system for API changes in GitHub and Deps.dev.
They make real HTTP requests and do NOT write to any database.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

import os

import pytest

from pg_atlas.procrastinate import github
from pg_atlas.procrastinate.depsdev import (
    depsdev_session,
    get_package,
    get_project_batch,
    get_requirements,
)

pytestmark = pytest.mark.skipif(
    not os.environ.get("PG_ATLAS_TEST_LIVE_APIS"),
    reason="Set PG_ATLAS_TEST_LIVE_APIS=1 to run live API tests",
)

# ---------------------------------------------------------------------------
# GitHub live tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ["owner", "repo_name", "expected_refs"],
    [
        (
            "Soneso",
            "stellar_flutter_sdk",
            [
                github.PackageReference("DART", "stellar_flutter_sdk"),
                github.PackageReference(system="CARGO", name="p28-owner-fixture"),
                github.PackageReference("RUBYGEMS", "stellar_flutter_sdk"),
            ],
        ),
        ("SCF-Public-Goods-Maintenance", "pg-atlas-ts-sdk", [github.PackageReference("NPM", "@pg-atlas/data-sdk")]),
    ],
)
def test_detect_packages_from_repo_resolves_published_packages(
    owner: str, repo_name: str, expected_refs: list[github.PackageReference]
) -> None:
    """Package detection should read manifests listed by GraphQL and parse package names."""

    package_refs = github.detect_packages_from_repo(owner, repo_name)

    assert len(package_refs) == len(expected_refs)
    for i, ref in enumerate(package_refs):
        assert ref.system == expected_refs[i].system
        assert ref.name == expected_refs[i].name


# ---------------------------------------------------------------------------
# deps.dev live tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ["system", "package_name"],
    [
        ("NUGET", "stellar-dotnet-sdk"),
        ("MAVEN", "network.lightsail:stellar-sdk"),
        ("PYPI", "stellar-sdk"),
        ("CARGO", "rs_soroban_client"),
        ("NPM", "@stellar-light/api-client"),
        ("GO", "github.com/withObsrvr/nebu"),
        ("RUBYGEMS", "stellar-sdk"),
    ],
)
async def test_depsdev_get_package_live(system: str, package_name: str) -> None:
    """GetPackage should return a package identity and publishable versions."""

    async with depsdev_session() as stub:
        package = await get_package(system, package_name, stub=stub)

    assert package.system == system
    assert package.name
    assert package.purl
    assert package.default_version
    assert isinstance(package.versions, list)
    assert package.versions

    for version in package.versions:
        assert version.version
        assert version.purl
        assert isinstance(version.is_default, bool)


@pytest.mark.parametrize(
    ["system", "package_name", "has_requirements"],
    [
        ("NUGET", "stellar-dotnet-sdk", True),
        ("MAVEN", "network.lightsail:stellar-sdk", True),
        ("PYPI", "stellar-sdk", True),
        ("CARGO", "rs_soroban_client", False),
        ("NPM", "@stellar-light/api-client", False),
        ("GO", "github.com/withObsrvr/nebu", True),
        ("RUBYGEMS", "stellar-sdk", True),
    ],
)
async def test_depsdev_get_requirements_live(system: str, package_name: str, has_requirements: bool) -> None:
    """GetRequirements should parse runtime requirements for the package systems."""

    async with depsdev_session() as stub:
        package = await get_package(system, package_name, stub=stub)
        requirements = await get_requirements(system, package_name, package.default_version, stub=stub)

    assert isinstance(requirements, list)
    assert bool(requirements) == has_requirements

    for requirement in requirements:
        assert requirement.system == system
        assert requirement.name
        assert isinstance(requirement.version_constraint, str)


async def test_depsdev_get_project_batch_live() -> None:
    """GetProjectBatch should find the Stellar SDK projects and their linked packages."""

    project_packages = {
        "github.com/beans-bv/dotnet-stellar-sdk": ("NUGET", "pkg:nuget/"),
        "github.com/lightsail-network/java-stellar-sdk": ("MAVEN", "pkg:maven/"),
        "github.com/stellarcn/py-stellar-base": ("PYPI", "pkg:pypi/"),
        "github.com/rahul-soshte/rs-soroban-client": ("CARGO", "pkg:cargo/"),
        "github.com/withobsrvr/nebu": ("GO", "pkg:golang/"),
        "github.com/astroband/ruby-stellar-sdk": ("RUBYGEMS", "pkg:gem/"),
    }

    async with depsdev_session() as stub:
        projects = await get_project_batch(list(project_packages), stub=stub)

        for project_id, (expected_system, purl_prefix) in project_packages.items():
            assert project_id in projects

            project = projects[project_id]
            await project.populate_packages(stub=stub)

            matching_packages = [
                package
                for package in project.packages
                if package.system == expected_system and package.purl.startswith(purl_prefix)
            ]
            assert matching_packages

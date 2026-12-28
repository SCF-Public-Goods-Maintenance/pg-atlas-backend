"""
Tests for Procrastinate log parsers.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

import os
import subprocess
import sys
from pathlib import Path


def test_parse_bootstrap_log(tmp_path: Path) -> None:
    log_content = (
        "2026-07-17 10:05:00,123 INFO     worker: Starting\n"
        "Queue opengrants final status counts: todo=0 doing=0 succeeded=5 failed=0 cancelled=0 aborted=0\n"
        "2026-07-17 10:06:00,456 WARNING  task: Something odd happened\n"
        "Queue package-deps final status counts: todo=1 doing=0 succeeded=3 failed=1 cancelled=0 aborted=0\n"
        "Queue registry-crawl final status counts: todo=0 doing=0 succeeded=2 failed=0 cancelled=0 aborted=0\n"
        "2026-07-17 10:06:01,100 INFO     procrastinate.worker.worker: "
        "Starting job pg_atlas.procrastinate.tasks.crawl_github_dependents"
        "[101](repo='org/repo-a', owner='org')\n"
        "2026-07-17 10:06:01,200 INFO     procrastinate.worker: "
        "Job pg_atlas.procrastinate.tasks.crawl_github_dependents"
        "[101](repo='org/repo-a', owner='org') ended with status: Success, lasted 1.000 s\n"
        "2026-07-17 10:06:01,300 INFO     procrastinate.worker.worker: "
        "Starting job pg_atlas.procrastinate.tasks.crawl_github_dependents"
        "[102](repo='org/repo-b', owner='org')\n"
        "2026-07-17 10:06:01,400 ERROR    procrastinate.worker: "
        "Job pg_atlas.procrastinate.tasks.crawl_github_dependents"
        "[102](repo='org/repo-b', owner='org') ended with status: Failed, lasted 1.000 s\n"
        "2026-07-17 10:06:01,005 WARNING  task: another blemish\n"
        "2026-07-17 10:06:01,456 WARNING  task: registry-crawl unsupported ecosystem: "
        "system=CARGO purls=pkg:cargo/org/a pkg:cargo/org/b\n"
        "2026-07-17 10:07:00,789 ERROR    task: Critical failure\n"
    )
    log_file = tmp_path / "bootstrap.log"
    log_file.write_text(log_content)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-bootstrap-log.py"

    # emulate non-GitHub Actions environment
    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(log_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    stdout = result.stdout
    assert "opengrants_succeeded=5" in stdout
    assert "package_deps_failed=1" in stdout
    assert "registry_crawl_succeeded=2" in stdout
    assert "warning_count=2" in stdout
    assert "error_count=1" in stdout
    assert "warnings<<EOF\n\n* Something odd happened\n* another blemish\nEOF" in stdout
    assert "errors<<EOF\n\n* Critical failure\nEOF" in stdout
    assert "unsupported_ecosystem_group_count=1" in stdout
    assert "unsupported_ecosystem_purl_count=2" in stdout
    assert "- CARGO (2): pkg:cargo/org/a pkg:cargo/org/b" in stdout
    assert "github_dependents_crawl_started=2" in stdout
    assert "github_dependents_crawl_succeeded=1" in stdout
    assert "github_dependents_crawl_failed=1" in stdout


def test_parse_sbom_log(tmp_path: Path) -> None:
    log_content = """
2026-07-17 10:05:00,123 INFO     worker: Starting
2026-07-17 10:05:00,456 INFO  pg_atlas.ingestion.spdx: SPDX document parsed OK: name='foo' packages=43
Queue sbom final status counts: todo=1 doing=0 succeeded=1 failed=0 cancelled=0 aborted=0
"""
    log_file = tmp_path / "sbom.log"
    log_file.write_text(log_content)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-sbom-log.py"

    # emulate non-GitHub Actions environment
    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(log_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    stdout = result.stdout
    assert "sbom_succeeded=1" in stdout
    assert "error_count=0" in stdout
    assert "warnings=" not in stdout
    assert "spdx_details=- name='foo' packages=43" in stdout


def test_parse_gitlog_log(tmp_path: Path) -> None:
    worker_log = """
2026-07-17 10:05:00,123 INFO     worker: Starting
Queue gitlog final status counts: todo=0 doing=0 succeeded=4 failed=1 cancelled=0 aborted=0
2026-07-17 10:06:00,456 WARNING  task: Clone warning
Gitlog rate-limit stats: first_rate_limit_hit_after_n_repos=2 total_rate_limit_hits=5
Gitlog terminal failures marked private: https://github.com/org/private-repo
"""
    auth_log = "gh auth status: logged in"
    worker_file = tmp_path / "gitlog.log"
    auth_file = tmp_path / "gh-auth.log"
    worker_file.write_text(worker_log)
    auth_file.write_text(auth_log)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-gitlog-log.py"

    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(worker_file), str(auth_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    stdout = result.stdout
    assert "gitlog_succeeded=4" in stdout
    assert "gitlog_failed=1" in stdout
    assert "first_rate_limit_hit_after_n_repos=2" in stdout
    assert "total_rate_limit_hits=5" in stdout
    assert "terminal_failures_marked_private=https://github.com/org/private-repo" in stdout
    assert "gh_auth_status=gh auth status: logged in" in stdout


def test_parse_github_dependents_materialization_log(tmp_path: Path) -> None:
    log_content = (
        "2026-07-17 10:05:00,123 INFO     __main__: GitHub dependents materialization: "
        "active_observations_seen=2320 resolved_active_observations=55 "
        "active_edges_created=39 retired_observations_seen=13 "
        "resolved_retired_observations=0 retired_edges_removed=0 "
        "duration_seconds=0.109\n"
    )
    log_file = tmp_path / "github-dependents.log"
    log_file.write_text(log_content)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-materialize-github-dependents-log.py"

    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(log_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    stdout = result.stdout
    assert "github_dependents_active_observations=2320" in stdout
    assert "github_dependents_resolved_active_observations=55" in stdout
    assert "github_dependents_active_edges_created=39" in stdout
    assert "github_dependents_retired_observations=13" in stdout
    assert "github_dependents_resolved_retired_observations=0" in stdout
    assert "github_dependents_retired_edges_removed=0" in stdout
    assert "github_dependents_duration_seconds=0.109" in stdout


def test_parse_adoption_log(tmp_path: Path) -> None:
    log_content = (
        "2026-07-17 10:05:00,123 INFO     __main__: materialize_adoption_scores: "
        "repos_seen=144 repo_composites_computed=144 projects_seen=611 "
        "projects_scored=26 duration_seconds=0.158\n"
        "2026-07-17 10:05:00,456 INFO     __main__: project adoption materialization finished: "
        "repos_seen=144 repo_composites_computed=144 projects_seen=611 "
        "projects_scored=26 duration_seconds=0.158\n"
    )
    log_file = tmp_path / "adoption.log"
    log_file.write_text(log_content)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-materialize-adoption-log.py"

    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(log_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    stdout = result.stdout
    assert "adoption_repos_seen=144" in stdout
    assert "adoption_repo_composites_computed=144" in stdout
    assert "adoption_projects_seen=611" in stdout
    assert "adoption_projects_scored=26" in stdout
    assert "adoption_duration_seconds=0.158" in stdout


def _run_maintenance_parser(tmp_path: Path, log_content: str) -> str:
    log_file = tmp_path / "maintenance.log"
    log_file.write_text(log_content)

    script_path = Path(__file__).parent.parent.parent / ".github" / "scripts" / "parse-materialize-maintenance-log.py"

    env = os.environ.copy()
    env.pop("GITHUB_OUTPUT", None)

    result = subprocess.run(
        [sys.executable, str(script_path), str(log_file)],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    return result.stdout


def test_parse_maintenance_log(tmp_path: Path) -> None:
    stdout = _run_maintenance_parser(
        tmp_path,
        "2026-09-25 10:05:00,123 INFO     __main__: materialize_maintenance_profiles: "
        "repos_eligible=31 profiles_written=31 stale_profiles_cleared=2 artifacts_read=24 "
        "duration_seconds=4.512 pools: activity_recency.days_since_push=25\n"
        "2026-09-25 10:05:00,456 INFO     __main__: maintenance materialization finished: "
        "gate_skipped=False repos_eligible=31 profiles_written=31 stale_profiles_cleared=2 "
        "duration_seconds=4.512\n",
    )

    assert "maintenance_gate_skipped=False" in stdout
    assert "maintenance_repos_eligible=31" in stdout
    assert "maintenance_profiles_written=31" in stdout
    assert "maintenance_stale_profiles_cleared=2" in stdout
    assert "maintenance_duration_seconds=4.512" in stdout


def test_parse_maintenance_log_gate_skipped(tmp_path: Path) -> None:
    """A gated run with the metric disabled still reports that it skipped."""

    stdout = _run_maintenance_parser(
        tmp_path,
        "2026-09-25 10:05:00,100 INFO     __main__: materialize_maintenance_profiles: "
        "MAINTENANCE_METRIC_ENABLED is false, skipping gated run\n"
        "2026-09-25 10:05:00,101 INFO     __main__: maintenance materialization finished: "
        "gate_skipped=True repos_eligible=0 profiles_written=0 stale_profiles_cleared=0 "
        "duration_seconds=0.001\n",
    )

    assert "maintenance_gate_skipped=True" in stdout
    assert "maintenance_repos_eligible=0" in stdout
    assert "maintenance_profiles_written=0" in stdout

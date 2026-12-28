"""
Parse GitHub dependents graph materialization output for GitHub Actions.

Usage::

    python .github/scripts/parse-materialize-github-dependents-log.py github-dependents.log

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

# Add the scripts directory to sys.path to allow importing sibling modules
sys.path.insert(0, str(Path(__file__).parent))
from worker_log_utils import emit_github_output

_SUMMARY_RE = re.compile(
    r"GitHub dependents materialization: "
    r"active_observations_seen=(?P<active_observations>\d+) "
    r"resolved_active_observations=(?P<resolved_active_observations>\d+) "
    r"active_edges_created=(?P<active_edges_created>\d+) "
    r"retired_observations_seen=(?P<retired_observations>\d+) "
    r"resolved_retired_observations=(?P<resolved_retired_observations>\d+) "
    r"retired_edges_removed=(?P<retired_edges_removed>\d+) "
    r"duration_seconds=(?P<duration>[\d.]+)"
)


def parse_log(log_path: str) -> dict[str, str]:
    """
    Scan a tee'd GitHub dependents materialization log.

    Returns output key/value pairs for the final summary line.
    """
    path = Path(log_path)
    if not path.exists():
        return {}

    result: dict[str, str] = {}
    with path.open() as file:
        for line in file:
            match = _SUMMARY_RE.search(line)
            if match:
                result["github_dependents_active_observations"] = match.group("active_observations")
                result["github_dependents_resolved_active_observations"] = match.group("resolved_active_observations")
                result["github_dependents_active_edges_created"] = match.group("active_edges_created")
                result["github_dependents_retired_observations"] = match.group("retired_observations")
                result["github_dependents_resolved_retired_observations"] = match.group("resolved_retired_observations")
                result["github_dependents_retired_edges_removed"] = match.group("retired_edges_removed")
                result["github_dependents_duration_seconds"] = match.group("duration")

    return result


def main() -> None:
    """Entry point."""
    if len(sys.argv) < 2:
        print(f"Usage: {sys.argv[0]} <log-file>", file=sys.stderr)
        sys.exit(1)

    outputs = parse_log(sys.argv[1])
    emit_github_output({}, [], [], extra_outputs=outputs)


if __name__ == "__main__":
    main()

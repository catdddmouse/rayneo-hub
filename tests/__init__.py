"""Test package bootstrap: isolate all unit tests from host ~/.config/rayneo-hub/projects.json."""
from __future__ import annotations

import os
from pathlib import Path

_FIXTURES = Path(__file__).resolve().parent / "fixtures_projects.json"
# Always default unit tests to the repository's self-contained fixture config so CI and
# contributor machines get 100% deterministic results regardless of local host ~/.config.
os.environ["RAYNEO_PROJECTS_FILE"] = str(_FIXTURES)

# Ensure dummy git repo paths in fixtures exist for Path.exists() & .git checks in T3 routing tests.
_REPO_ROOT = Path("/tmp/rayneohub-test-repos")
for _name in ("alpha-api", "beta-client", "gamma-web", "delta-app", "rayneo-hub"):
    (_REPO_ROOT / _name / ".git").mkdir(parents=True, exist_ok=True)

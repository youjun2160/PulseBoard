"""Smoke test: prove the test harness itself works.

This is the project's first test. It asserts a real invariant (the version
string shipped in code equals the one declared for packaging), so a passing run
proves three things at once: `pulseboard` is importable from the src layout,
pytest collects from `tests/`, and the two version numbers cannot drift apart.
"""

import tomllib
from pathlib import Path

import pulseboard

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


def test_version_matches_pyproject() -> None:
    declared = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]["version"]
    assert pulseboard.__version__ == declared

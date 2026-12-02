import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("argument", ["patch", "minor", "major", "2.3.4"])
def test_bump_version_updates_only_the_version(tmp_path, argument):
    (tmp_path / "bin").mkdir()
    shutil.copy(ROOT / "bin" / "bump_version.py", tmp_path / "bin")
    manifest = tmp_path / "pyproject.toml"
    original = (ROOT / "pyproject.toml").read_text()
    before = tomllib.loads(original)
    current = before["project"]["version"]
    major, minor, patch = map(int, current.split("."))
    expected = {
        "patch": f"{major}.{minor}.{patch + 1}",
        "minor": f"{major}.{minor + 1}.0",
        "major": f"{major + 1}.0.0",
        "2.3.4": "2.3.4",
    }[argument]
    manifest.write_text(original)
    command = [sys.executable, str(tmp_path / "bin" / "bump_version.py"), argument]

    dry_run = subprocess.run(command + ["--dry-run"], capture_output=True, text=True)
    assert dry_run.returncode == 0
    assert dry_run.stdout.strip() == f"{current} -> {expected}"
    assert manifest.read_text() == original

    result = subprocess.run(command, capture_output=True, text=True)
    assert result.returncode == 0
    after = tomllib.loads(manifest.read_text())
    assert after["project"]["version"] == expected
    after["project"]["version"] = before["project"]["version"]
    assert after == before


def test_invalid_bump_does_not_change_manifest(tmp_path):
    (tmp_path / "bin").mkdir()
    shutil.copy(ROOT / "bin" / "bump_version.py", tmp_path / "bin")
    manifest = tmp_path / "pyproject.toml"
    original = (ROOT / "pyproject.toml").read_text()
    manifest.write_text(original)
    result = subprocess.run(
        [sys.executable, str(tmp_path / "bin" / "bump_version.py"), "invalid"],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert manifest.read_text() == original

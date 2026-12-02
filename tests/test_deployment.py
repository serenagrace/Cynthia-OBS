import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_headless_launcher_uses_xvfb_and_returns_obs_status(tmp_path):
    commands = tmp_path / "commands"
    commands.mkdir()
    for name in ("dirname", "rm"):
        (commands / name).symlink_to(shutil.which(name))
    xvfb = commands / "xvfb-run"
    xvfb.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$OBS_TEST_ARGS"\nexit 23\n')
    xvfb.chmod(0o755)
    args = tmp_path / "args"
    env = {
        **os.environ,
        "PATH": str(commands),
        "HOME": str(tmp_path),
        "OBS_TEST_ARGS": str(args),
    }

    result = subprocess.run(
        [str(ROOT / "bin" / "obs.sh"), "--once"],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 23
    assert "using Xvfb" in result.stderr
    assert args.read_text().splitlines() == [
        "-a",
        "-s",
        "-screen 0 1920x1080x24",
        "obs",
        "--disable-shutdown-check",
        "--minimize-to-tray",
    ]


def test_sample_unit_and_scene_reference_plugin_assets():
    manifest = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert set(manifest["tool"]["cynthia"]["plugin"]["files"]) == {
        "bin/obs.sh",
        "deploy/cynthia-obs.service",
        "deploy/cynthia-guardian.service",
        "deploy/cynthia-guardian-failed.service",
        "deploy/xorg-headless.conf",
        "deploy/obs/Cynthia.json",
    }
    assert os.access(ROOT / "bin" / "obs.sh", os.X_OK)
    unit = (ROOT / "deploy" / "cynthia-obs.service").read_text()
    assert "ExecStart=/srv/usr/cynthia/bin/obs.sh --once" in unit
    assert (ROOT / "deploy" / "xorg-headless.conf").is_file()
    scene = json.loads((ROOT / "deploy" / "obs" / "Cynthia.json").read_text())
    assert scene["name"] == "Cynthia"


def test_guardian_units_run_standalone_plugin_and_contain_obs_on_failure():
    unit = (ROOT / "deploy" / "cynthia-guardian.service").read_text()
    failed = (ROOT / "deploy" / "cynthia-guardian-failed.service").read_text()
    assert "OnFailure=cynthia-guardian-failed.service" in unit
    assert "-m cynthia_obs.guardian.supervisor" in unit
    assert "WatchdogSec=60" in unit
    assert "-m cynthia_obs.guardian.guardian_emergency" in failed
    assert (
        "ExecStopPost=/usr/bin/systemctl --no-block stop cynthia-obs.service" in failed
    )


@pytest.fixture(scope="module")
def guardian_wheel(tmp_path_factory):
    directory = tmp_path_factory.mktemp("guardian-wheel")
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from setuptools.build_meta import build_wheel; "
            "build_wheel(sys.argv[1])",
            str(directory),
        ],
        cwd=ROOT,
        env={**os.environ, "TMPDIR": str(directory)},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return next(directory.glob("*.whl"))


@pytest.mark.parametrize(
    "module",
    ["cynthia_obs.guardian.supervisor", "cynthia_obs.guardian.guardian_emergency"],
)
def test_packaged_guardian_imports_and_help_without_bot_plugins(
    guardian_wheel, tmp_path, module
):
    code = """
import importlib
import importlib.abc
import runpy
import sys

sys.path.insert(0, sys.argv[1])
blocked = (
    "cynthia", "cycapture", "cystream", "cynthia_obs.daemon",
    "cynthia_obs.feed", "cynthia_obs.control", "cynthia_obs.applications",
    "cynthia_obs.lifecycle",
)

def forbidden(name):
    return any(name == prefix or name.startswith(prefix + ".") for prefix in blocked)

class RejectBotImports(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if forbidden(fullname):
            raise RuntimeError("Independent guardian imported " + fullname)

sys.meta_path.insert(0, RejectBotImports())
for name in (
    "cynthia_obs.guardian.guardian_obs",
    "cynthia_obs.guardian.guardian_stream",
    "cynthia_obs.guardian.guardian_state",
    "cynthia_obs.guardian.guardian_policy",
):
    loaded = importlib.import_module(name)
    assert sys.argv[1] in loaded.__file__, loaded.__file__
module = sys.argv[2]
sys.argv = [module, "--help"]
try:
    runpy.run_module(module, run_name="__main__")
except SystemExit as error:
    assert error.code == 0, error.code
else:
    raise AssertionError("Guardian did not process --help")
assert not any(forbidden(name) for name in sys.modules)
"""
    result = subprocess.run(
        [sys.executable, "-I", "-c", code, str(guardian_wheel), module],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "usage:" in result.stdout

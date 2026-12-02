import json
import os
import shutil
import subprocess
import tomllib
from pathlib import Path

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
        "deploy/xorg-headless.conf",
        "deploy/obs/Cynthia.json",
    }
    assert os.access(ROOT / "bin" / "obs.sh", os.X_OK)
    unit = (ROOT / "deploy" / "cynthia-obs.service").read_text()
    assert "ExecStart=/srv/usr/cynthia/bin/obs.sh --once" in unit
    assert (ROOT / "deploy" / "xorg-headless.conf").is_file()
    scene = json.loads((ROOT / "deploy" / "obs" / "Cynthia.json").read_text())
    assert scene["name"] == "Cynthia"

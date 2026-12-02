# Cynthia OBS

[![Cynthia](https://img.shields.io/github/v/release/serenagrace/cynthia?label=Cynthia)](https://github.com/serenagrace/cynthia)
[![Tests](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml/badge.svg)](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml)
[![OBS Studio](https://img.shields.io/badge/OBS_Studio-302E31?logo=obsstudio&logoColor=white)](https://obsproject.com/)

OBS control, layout synchronization, and capture-feed processing for Cynthia.
CyCapture is required. Install a Cynthia build with plugin support, then
configure both repositories in `plugins.toml`:

```toml
[[plugins]]
name = "cycapture"
repository = "https://github.com/serenagrace/cycapture.git"

[[plugins]]
name = "cynthia-obs"
repository = "https://github.com/serenagrace/cynthia-obs.git"
```

Install plugins as the non-root owner of the virtual environment and restart
Cynthia. Existing `obs` and `obsfeed` settings remain in `config.yaml`; OBS
WebSocket credentials belong in the working-directory `.env`.

## Optional headless OBS service

The sample service, launcher, NVIDIA Xorg configuration, and OBS scene
collection are in this repository's `deploy/` and `bin/obs.sh`. The updated
Cynthia plugin manager copies them into the same paths in its working directory
on installation or an approved update. It preserves existing and locally
modified files and logs conflicts; check those files before starting OBS.

Back up existing units and OBS profiles. Review `deploy/cynthia-obs.service`,
set its `User=`, `WorkingDirectory=`, and `ExecStart=` for your host, then
install it under `/etc/systemd/system/` and run `systemctl daemon-reload`.
Coordinate any restart with the operator; do not run two OBS supervisors.
Import `deploy/obs/Cynthia.json` into OBS if you want the sample scene.
The launcher tries the installed NVIDIA Xorg configuration, then falls back to
Xvfb. It requires the corresponding host tools and headless-display permissions.
Before removing this plugin from `plugins.toml`, stop or reconfigure any service
using its launcher. On the next startup, Cynthia removes unchanged managed
copies, but preserves edited files, installed systemd units, OBS profiles, and
the Python package.

Python 3.11, FFmpeg and OBS Studio with its WebSocket server are required.
Python dependencies are declared in `pyproject.toml`. For development, install
`.[dev]`, run `pre-commit install`, and run `python -m pytest`.

To bump the package version, run `python bin/bump_version.py patch` (or
`minor`, `major`, or an explicit `X.Y.Z`); add `--dry-run` to preview it.

Licensed under GPL-3.0-or-later; see [LICENSE](LICENSE).

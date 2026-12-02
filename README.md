# Cynthia OBS

[![Cynthia](https://img.shields.io/github/v/release/serenagrace/cynthia?label=Cynthia)](https://github.com/serenagrace/cynthia)
[![Tests](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml/badge.svg)](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml)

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

Python 3.11, FFmpeg and OBS Studio with its WebSocket server are required.
Python dependencies are declared in `pyproject.toml`. For development, install
`.[dev]`, run `pre-commit install`, and run `python -m pytest`.

To bump the package version, run `python bin/bump_version.py patch` (or
`minor`, `major`, or an explicit `X.Y.Z`); add `--dry-run` to preview it.

Licensed under GPL-3.0-or-later; see [LICENSE](LICENSE).

# Cynthia OBS

[![Cynthia](https://img.shields.io/github/v/release/serenagrace/cynthia?label=Cynthia)](https://github.com/serenagrace/cynthia)
[![Tests](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml/badge.svg)](https://github.com/serenagrace/cynthia-obs/actions/workflows/tests.yml)
[![OBS Studio](https://img.shields.io/badge/OBS_Studio-302E31?logo=obsstudio&logoColor=white)](https://obsproject.com/)

OBS control, layout synchronization, and capture-feed processing for Cynthia.
CyCapture is required.

## Installation

Install OBS Studio, FFmpeg, and the optional headless display:

```bash
# Debian / Ubuntu
sudo apt install obs-studio ffmpeg xvfb

# Arch Linux
sudo pacman -S obs-studio obs-studio-plugin-browser ffmpeg xorg-server-xvfb
```

OBS 28 or newer includes obs-websocket. Overlay panes require OBS Browser
Source; see the [OBS Linux guide](https://obsproject.com/kb/linux-installation)
if it is missing. The capture feed needs an NVIDIA GPU and driver and FFmpeg
with `h264_nvenc`. See [CyCapture](https://github.com/serenagrace/cycapture)
for its capture-device dependencies.

For the optional NVIDIA headless Xorg display, also install:

```bash
# Debian / Ubuntu
sudo apt install xserver-xorg-core

# Arch Linux
sudo pacman -S xorg-server
```

Install Cynthia with Python 3.11 and configure both plugins in `plugins.toml`:

```toml
plugins = ["serenagrace/cycapture", "serenagrace/cynthia-obs"]
```

Shorthand requires Cynthia 2.0.3 or later. Merge entries into your existing
`plugins` array. Older hosts require explicitly named `[[plugins]]`
entries with full GitHub URLs.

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

## Independent recovery guardian

The separately supervised guardian and its emergency fallback are in
`cynthia_obs.guardian`, not in the bot process. Its parent package remains
import-free: guardian startup never imports Cynthia,
CyCapture, or the bot-side OBS daemon. Regression tests build the wheel and
reject those imports while exercising both guardian entry modules.
The guardian needs
`obsws-python` and `python-dotenv`; its sample units are in `deploy/` and are
copied by the plugin manager from this checkout. Review paths, credentials,
permissions, and watchdog setup before installing units. The BRB scene uses
built-in OBS color and text sources; no external media file is needed.
The core's `cynthia-bot.service` and this plugin's OBS, guardian, and
failed-guardian units form one supervision scheme. The failure unit still
stops OBS even if the guardian fails, and both share the persistent state
directory and lock. Do not remove the package while these units are active.

For an upgrade from core `tools.*` guardian modules, schedule a broadcast
outage and stop OBS and guardian-managed processes. Install the new plugin in
the service Python, verify imports, and install both reviewed guardian units
together before starting them. Existing local files and installed units are
not automatically replaced. Socket and state formats remain unchanged; keep
the state and hourly reboot cooldown. For rollback, stop the broadcast and
services, then restore both old units and the matching old core checkout,
or restore a previous supervision scheme; never run two guardians. Retain the
state. See Cynthia's operations guide for full safety and recovery limitations.

## Development

Install the Python 3.11 development dependencies, then run
`env/bin/pre-commit install --install-hooks` to enable formatting checks on
commits and pushes. Activate `env` before running `bin/black.sh` to format the
project.

Licensed under GPL-3.0-or-later; see [LICENSE](LICENSE).

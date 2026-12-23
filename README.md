# Cynthia OBS

OBS control, capture feeds, layouts, and the independent Rowan recovery supervisor.
Requires CyCapture.

## Getting started

Use Cynthia 2.3+ and Python 3.11. Install OBS 28+, FFmpeg, and an OBS
Browser Source plugin for overlays. The capture feed requires an NVIDIA driver
and FFmpeg's `h264_nvenc`; headless operation also needs Xvfb or NVIDIA Xorg.

Merge into `plugins.toml` and restart through Cynthia's non-root environment:

```toml
plugins = ["serenagrace/cynthia-obs"]
```

Configure `obs`/`obsfeed` in `config.yaml` and `OBS_WS_HOST`, `OBS_WS_PORT`,
`OBS_WS_PASSWORD` in the private working-directory `.env`.
Use `/obs` for output/layout controls.

## FAQ

**Can Cynthia manage the OBS process?** The optional reviewed service in `deploy/`
lets Cynthia manage OBS. Closing is refused while streaming, recording, or output
state is unknown. Do not run another OBS instance alongside it or start output
from an external client during a process change.

**Is Rowan automatic?** No. Review and install matching bot, OBS, Rowan, and
failed-Rowan units as one supervision scheme. Preserve local profiles and
persistent recovery state; never run old and new supervisors together.

**What happens on removal or upgrade?** Edited deployment files and installed
units are preserved. Stop or reconfigure dependent services before removing the
package. Recovery reduces risk; it cannot guarantee recovery from a hung kernel.

[OBS setup](https://serenegrace.io/docs/cynthia/plugins/cynthia-obs/) and
[operations](https://serenegrace.io/docs/cynthia/operations/).
Licensed under [GPL-3.0-or-later](LICENSE).

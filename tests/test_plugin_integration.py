import asyncio
from pathlib import Path
from types import SimpleNamespace

from cycapture import frames
from cynthia.daemons import dman as dman_module
from cynthia.plugins import Plugin, PluginManager, read_manifest
from cynthia.utils.config import Config
from cynthia.utils.namespace import Namespace

from cynthia_obs import daemon, feed


def manifests():
    capture = Plugin(
        "cycapture",
        "https://github.com/serenagrace/cycapture.git",
        daemons=("cycapture.uvc:UVCDaemon", "cycapture.audio:AudioDaemon"),
        replaces=("UVCDaemon", "AudioDaemon"),
        resource_provider="cycapture.frames:shared_resources",
    )
    obs = read_manifest(
        Path(__file__).resolve().parents[1],
        Plugin("cynthia-obs", "https://github.com/serenagrace/cynthia-obs.git"),
    )
    return capture, obs


def test_obs_plugin_requires_capture(tmp_path):
    _, obs = manifests()
    manager = PluginManager(tmp_path / "plugins.toml")
    assert manager._ordered({"cynthia-obs": obs}) == []
    assert "cycapture" in manager.errors["cynthia-obs"]


def test_dman_registers_obs_with_capture_without_starting_hardware(
    monkeypatch, tmp_path
):
    capture, obs = manifests()
    monkeypatch.setattr(frames.FB0, "shape", lambda: (4, 4, 3))
    monkeypatch.setattr(frames.FB0, "native_shape", lambda: (6, 4))
    monkeypatch.setattr(dman_module.DMan, "run_daemons", lambda self: None)
    monkeypatch.setattr(
        dman_module.pkgutil,
        "walk_packages",
        lambda *args, **kwargs: [
            SimpleNamespace(name="cynthia.daemons.uvc"),
            SimpleNamespace(name="cynthia.daemons.audio"),
            SimpleNamespace(name="cynthia.daemons.obs.daemon"),
            SimpleNamespace(name="cynthia.daemons.obsfeed"),
        ],
    )
    plugins = PluginManager(tmp_path / "plugins.toml")
    plugins.active = {"cycapture": capture, "cynthia-obs": obs}
    context = SimpleNamespace(
        plugins=plugins,
        config=Config({}),
        env=Namespace({}),
        args=Namespace({}),
        drive_path=str(tmp_path),
    )
    manager = dman_module.DMan(context)
    try:
        assert not plugins.errors
        assert manager.loaded_daemons["OBSDaemon"] is daemon.OBSDaemon
        assert manager.loaded_daemons["OBSFeedDaemon"] is feed.OBSFeedDaemon
        assert type(manager.resources["cycapture.video"]) is frames.FrameRing
    finally:
        asyncio.run(manager.stop_daemons())

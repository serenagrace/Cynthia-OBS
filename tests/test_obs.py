from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from cycapture.streamcfg import init_settings

from cynthia_obs.control import OBSControl
from cynthia_obs.layout import LayoutError, load_layout, normalize, source_name


def uns(**values):
    state = dict(
        web_viewers=0,
        obs_active=False,
        web_fps=30,
        web_height=720,
        obs_fps=60,
        obs_height=1080,
    )
    return SimpleNamespace(**{**state, **values})


def test_obs_control_reconnects_after_websocket_disconnect(monkeypatch):
    from websocket import WebSocketConnectionClosedException

    from cynthia_obs.control import OBSError

    first, second = Mock(), Mock()
    first.set_video_settings.side_effect = WebSocketConnectionClosedException(
        "Connection to remote host was lost."
    )
    second.set_video_settings.return_value = None
    clients = Mock(side_effect=[first, second])
    monkeypatch.setattr("cynthia_obs.control.obsws.ReqClient", clients)
    control = OBSControl()

    with pytest.raises(OBSError, match="Lost the OBS connection"):
        control.set_video(1080, 60)
    first.set_video_settings.assert_called_once()
    first.base_client.ws.close.assert_called_once()
    assert not control.connected

    control.set_video(1080, 60)
    second.set_video_settings.assert_called_once()
    assert clients.call_count == 2


def test_obs_control_reports_websocket_error_during_connect(monkeypatch):
    from websocket import WebSocketConnectionClosedException

    from cynthia_obs.control import OBSError

    monkeypatch.setattr(
        "cynthia_obs.control.obsws.ReqClient",
        Mock(side_effect=WebSocketConnectionClosedException("closed")),
    )
    with pytest.raises(OBSError, match="Can't reach OBS"):
        OBSControl().status()


@pytest.mark.parametrize("active", [False, True])
def test_obs_poll_waits_for_stable_connection_before_preparing(monkeypatch, active):
    import asyncio
    from unittest.mock import AsyncMock

    from cynthia_obs import daemon as obs_module

    async def exercise():
        daemon = obs_daemon()
        daemon.ns = SimpleNamespace(run=True)
        daemon.was_connected = False
        daemon._prepare_after = None
        daemon.status = AsyncMock(
            return_value={"streaming": active, "recording": False}
        )
        daemon._set_active = AsyncMock()
        daemon.restart_due = Mock(return_value=False)
        daemon.no_signal_due = Mock(return_value=False)
        daemon._output = AsyncMock()
        daemon._apply_layout_quietly = AsyncMock()
        task = asyncio.create_task(daemon._poll_loop())
        try:
            await asyncio.sleep(0.03)
            assert daemon.status.await_count >= 2
            daemon._output.assert_not_awaited()
            daemon._apply_layout_quietly.assert_not_awaited()
            await asyncio.sleep(0.12)
            assert daemon._output.await_count == (0 if active else 1)
            daemon._apply_layout_quietly.assert_awaited_once()
        finally:
            daemon.ns.run = False
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(obs_module, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(obs_module, "OBS_STARTUP_GRACE_SECONDS", 0.08)
    asyncio.run(exercise())


def test_obs_poll_restarts_startup_grace_after_disconnect(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    from cynthia_obs import daemon as obs_module
    from cynthia_obs.control import OBSError

    async def exercise():
        daemon = obs_daemon()
        daemon.ns = SimpleNamespace(run=True)
        daemon.was_connected = False
        daemon._prepare_after = None
        disconnect = False
        reconnected = asyncio.Event()

        async def status():
            nonlocal disconnect
            if disconnect:
                disconnect = False
                raise OBSError("Lost the OBS connection")
            if not daemon.was_connected:
                reconnected.set()
            return {"streaming": False, "recording": False}

        daemon.status = status
        daemon._set_active = AsyncMock()
        daemon.restart_due = Mock(return_value=False)
        daemon.no_signal_due = Mock(return_value=False)
        daemon._output = AsyncMock()
        daemon._apply_layout_quietly = AsyncMock()
        task = asyncio.create_task(daemon._poll_loop())
        try:
            await asyncio.wait_for(reconnected.wait(), 1)
            reconnected.clear()
            await asyncio.sleep(0.06)
            disconnect = True
            await asyncio.wait_for(reconnected.wait(), 1)
            await asyncio.sleep(0.04)
            daemon._output.assert_not_awaited()
            await asyncio.sleep(0.1)
            daemon._output.assert_awaited_once()
            daemon._apply_layout_quietly.assert_awaited_once()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(obs_module, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(obs_module, "OBS_STARTUP_GRACE_SECONDS", 0.1)
    asyncio.run(exercise())


def test_obs_poll_survives_disconnect_during_video_setup(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    from cynthia_obs import daemon as obs_module
    from cynthia_obs.control import OBSError

    async def exercise():
        daemon = obs_daemon()
        daemon.ns = SimpleNamespace(run=True)
        daemon.was_connected = False
        daemon._prepare_after = None
        failed = asyncio.Event()
        prepared = asyncio.Event()
        daemon.obs.connected = True

        async def status():
            daemon.obs.connected = True
            return {"streaming": False, "recording": False}

        async def output(*args):
            if not failed.is_set():
                daemon.obs.connected = False
                failed.set()
                raise OBSError("Lost the OBS connection")
            prepared.set()

        daemon.status = status
        daemon._set_active = AsyncMock()
        daemon.restart_due = Mock(return_value=False)
        daemon.no_signal_due = Mock(return_value=False)
        daemon._output = AsyncMock(side_effect=output)
        daemon._apply_layout_quietly = AsyncMock()
        task = asyncio.create_task(daemon._poll_loop())
        try:
            await asyncio.wait_for(failed.wait(), 1)
            daemon._apply_layout_quietly.assert_not_awaited()
            await asyncio.wait_for(prepared.wait(), 1)
            assert not task.done()
            daemon._apply_layout_quietly.assert_awaited_once()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(obs_module, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(obs_module, "OBS_STARTUP_GRACE_SECONDS", 0.02)
    asyncio.run(exercise())


def test_layout_validation(tmp_path):
    panes = normalize({"panes": [{"name": "inputs", "w": 0.5}]})
    assert panes[0]["kind"] == "inputs" and panes[0]["w"] == 0.5
    assert source_name({"name": "v", "kind": "video"}) == "Cynthia Feed"
    for bad in (
        {"panes": [{"name": "a", "kind": "nope"}]},
        {"panes": [{"name": "a", "kind": "chat", "x": 2}]},
        {"panes": [{"name": "a", "kind": "url"}]},
        {"panes": [{"name": "a", "kind": "chat"}, {"name": "a", "kind": "chat"}]},
    ):
        with pytest.raises(LayoutError):
            normalize(bad)
    assert load_layout(tmp_path / "missing.yaml")  # built-in default
    (tmp_path / "l.yaml").write_text("panes:\n- {name: stats, visible: false}\n")
    assert load_layout(tmp_path / "l.yaml")[0]["visible"] is False


class FakeOBS(OBSControl):
    """Records requests instead of talking to OBS."""

    def __init__(self, inputs=None):
        super().__init__(scene="Cynthia")
        self.calls = []
        self.inputs = inputs or {}

    def call(self, name, *args, **kwargs):
        self.calls.append((name, args))
        result = {
            "get_scene_list": SimpleNamespace(scenes=[{"sceneName": "Cynthia"}]),
            "get_video_settings": SimpleNamespace(
                base_width=1920, base_height=1080, fps_numerator=60, fps_denominator=1
            ),
            "get_input_list": SimpleNamespace(
                inputs=[
                    {"inputName": n, "inputKind": k} for n, k in self.inputs.items()
                ]
            ),
            "get_scene_item_list": SimpleNamespace(scene_items=[]),
            "create_input": SimpleNamespace(scene_item_id=7),
            "create_scene_item": SimpleNamespace(scene_item_id=8),
        }
        return result.get(name)


def test_apply_layout_creates_orders_and_prunes_sources():
    obs = FakeOBS({"Cynthia old": "browser_source", "Someone else": "browser_source"})
    panes = normalize(
        {
            "panes": [
                {"name": "video", "kind": "video"},
                {"name": "chat", "x": 0.5, "y": 0.5, "w": 0.5, "h": 0.5},
            ]
        }
    )
    assert obs.apply_layout(panes) == 2
    made = [c for c in obs.calls if c[0] == "create_input"]
    assert [c[1][1] for c in made] == ["Cynthia Feed", "Cynthia chat"]
    chat_settings = made[1][1][3]
    assert chat_settings["url"] == "http://127.0.0.1:8000/pane/chat"
    assert (chat_settings["width"], chat_settings["height"]) == (960, 540)
    assert ("remove_input", ("Cynthia old",)) in obs.calls
    assert ("remove_input", ("Someone else",)) not in obs.calls
    transform = [c for c in obs.calls if c[0] == "set_scene_item_transform"][1][1][2]
    assert (transform["positionX"], transform["positionY"]) == (960, 540)


def test_layout_uses_each_pane_owners_listener():
    obs = FakeOBS({})
    panes = normalize(
        {"panes": [{"name": "chat"}, {"name": "ssim"}, {"name": "stats"}]}
    )
    obs.apply_layout(panes, web_port=8000, pane_ports={"chat": 8001, "ssim": 8002})
    urls = {
        args[1]: args[3]["url"] for name, args in obs.calls if name == "create_input"
    }
    assert urls == {
        "Cynthia chat": "http://127.0.0.1:8001/pane/chat",
        "Cynthia ssim": "http://127.0.0.1:8002/pane/ssim",
        "Cynthia stats": "http://127.0.0.1:8000/pane/stats",
    }


def obs_daemon(config=None, uns=None):
    """Build the OBS service without starting its managed child process."""
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from cynthia_obs.daemon import OBSDaemon

    daemon = OBSDaemon.__new__(OBSDaemon)
    daemon.context = SimpleNamespace(
        config=config or {},
        uns=uns or SimpleNamespace(),
        notify=AsyncMock(),
        resources={"cycapture.video": Mock()},
    )
    daemon.obs = Mock()
    daemon._output_lock = asyncio.Lock()
    daemon._output_worker = None
    daemon._output_stalled = False
    daemon.restart_task = None
    daemon.no_signal_since = None
    return daemon


@pytest.mark.parametrize(
    "status",
    [
        {"streaming": True, "recording": False},
        {"streaming": False, "recording": True},
        {"streaming": None, "recording": False},
    ],
)
def test_obs_process_refuses_unsafe_shutdown(status):
    import asyncio

    from cynthia_obs.control import OBSError

    daemon = obs_daemon()
    daemon._unit_state = Mock(return_value="active")
    daemon._systemctl = Mock()
    daemon.obs.status.return_value = status
    with pytest.raises(OBSError):
        asyncio.run(daemon.set_process(False))
    daemon._systemctl.assert_not_called()


def test_obs_process_stops_only_confirmed_idle_managed_unit():
    import asyncio

    daemon = obs_daemon()
    daemon._unit_state = Mock(side_effect=["active", "inactive"])
    daemon._systemctl = Mock()
    daemon.obs.status.return_value = {"streaming": False, "recording": False}
    assert asyncio.run(daemon.set_process(False)) == {"running": False}
    daemon._systemctl.assert_called_once_with("stop", "cynthia-obs.service")


def test_shutdown_stream_skips_confirmed_closed_obs():
    import asyncio

    from cynthia_obs.control import OBSError

    daemon = obs_daemon()
    daemon.obs.status.side_effect = OBSError("Cannot connect")
    daemon._process_state = Mock(return_value={"closed": True})
    assert asyncio.run(daemon.end_stream()) is False
    daemon.obs.stop_stream.assert_not_called()


@pytest.mark.parametrize("state", [{"closed": False}, None])
def test_shutdown_stream_reports_unconfirmed_obs(state):
    import asyncio

    from cynthia_obs.control import OBSError

    daemon = obs_daemon()
    daemon.obs.status.side_effect = OBSError("Cannot connect")
    daemon._process_state = Mock(
        side_effect=OBSError("Unknown state") if state is None else None,
        return_value=state,
    )
    with pytest.raises(OBSError, match="Cannot connect"):
        asyncio.run(daemon.end_stream())


def test_obs_process_requires_managed_service_and_local_socket(monkeypatch):
    import asyncio

    from cynthia_obs.control import OBSError

    daemon = obs_daemon()
    daemon.obs.host, daemon.obs.port = "127.0.0.1", 4455
    daemon._unit_state = Mock(side_effect=["inactive", "inactive", "active"])
    daemon._systemctl = Mock()
    monkeypatch.setattr(
        "cynthia_obs.daemon.socket.create_connection",
        Mock(side_effect=ConnectionRefusedError()),
    )
    monkeypatch.setattr(
        "cynthia_obs.daemon.subprocess.run", Mock(return_value=Mock(returncode=1))
    )
    assert asyncio.run(daemon.set_process(True)) == {"running": True}
    daemon._systemctl.assert_called_once_with("start", "cynthia-obs.service")

    daemon._unit_state = Mock(return_value="inactive")
    daemon.obs.host = "remote.example"
    with pytest.raises(OBSError, match="remote"):
        asyncio.run(daemon.process_state())


@pytest.mark.parametrize("returncode", [0, 2])
def test_obs_refused_socket_does_not_hide_unmanaged_or_unknown_process(
    monkeypatch, returncode
):
    import asyncio

    from cynthia_obs.control import OBSError

    daemon = obs_daemon()
    daemon.obs.host, daemon.obs.port = "127.0.0.1", 4455
    daemon._unit_state = Mock(return_value="inactive")
    monkeypatch.setattr(
        "cynthia_obs.daemon.socket.create_connection",
        Mock(side_effect=ConnectionRefusedError()),
    )
    monkeypatch.setattr(
        "cynthia_obs.daemon.subprocess.run",
        Mock(return_value=Mock(returncode=returncode)),
    )
    if returncode == 0:
        assert asyncio.run(daemon.process_state()) == {"closed": False}
    else:
        with pytest.raises(OBSError, match="could not be confirmed"):
            asyncio.run(daemon.process_state())


def test_obs_start_prepares_archive_gpu_before_starting_service(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    events = []
    daemon = obs_daemon()
    daemon.obs.host, daemon.obs.port = "127.0.0.1", 4455
    daemon.context._endpoints = {"LibrarianDaemon": "archive"}

    async def request(*args, **kwargs):
        events.append("prepare")
        return {"prepared": True}

    daemon.context.request = AsyncMock(side_effect=request)
    daemon._unit_state = Mock(
        side_effect=["inactive", "inactive", "inactive", "active"]
    )
    daemon._systemctl = Mock(side_effect=lambda *args: events.append("start"))
    monkeypatch.setattr(
        "cynthia_obs.daemon.socket.create_connection",
        Mock(side_effect=ConnectionRefusedError()),
    )
    monkeypatch.setattr(
        "cynthia_obs.daemon.subprocess.run", Mock(return_value=Mock(returncode=1))
    )
    assert asyncio.run(daemon.set_process(True)) == {"running": True}
    assert events == ["prepare", "start"]


def test_obs_video_commands_sync_feed_without_writing_snapshots():
    import asyncio
    from unittest.mock import AsyncMock

    class ReadOnlyState:
        obs_fps = 60
        obs_height = 1080

        def __setattr__(self, key, value):
            raise AssertionError("OBS must not write feed snapshots")

    calls = []
    daemon = obs_daemon({"obs_auto_sync": True}, ReadOnlyState())

    async def request(peer, operation, **arguments):
        calls.append(("request", peer, operation, arguments))

    daemon.context.request = AsyncMock(side_effect=request)
    daemon.obs.set_video.side_effect = lambda height, fps: calls.append(
        ("video", height, fps)
    )
    daemon._apply_layout = lambda: calls.append(("layout",)) or 3

    async def exercise():
        await daemon.configured()
        daemon.context.request.assert_not_awaited()
        await daemon.set_video(720, 30)
        assert await daemon.prepare(480, 24) == 3

    asyncio.run(exercise())
    assert calls == [
        (
            "request",
            "OBSFeedDaemon",
            "settings",
            {"timeout": 2, "obs_height": 720, "obs_fps": 30},
        ),
        ("video", 720, 30),
        (
            "request",
            "OBSFeedDaemon",
            "settings",
            {"timeout": 2, "obs_height": 480, "obs_fps": 24},
        ),
        ("video", 480, 24),
        ("layout",),
    ]


def test_obs_video_continues_when_feed_service_unavailable():
    import asyncio
    from unittest.mock import AsyncMock

    from cynthia.utils.ipc import DaemonUnavailable

    daemon = obs_daemon()
    daemon.context.request = AsyncMock(side_effect=DaemonUnavailable("offline"))
    daemon._apply_layout = lambda: 1

    async def exercise():
        await daemon.set_video(720, 30)
        assert await daemon.prepare(480, 24) == 1

    asyncio.run(exercise())
    assert daemon.obs.set_video.call_args_list[0].args == (720, 30)
    assert daemon.obs.set_video.call_args_list[1].args == (480, 24)


def test_cancelled_obs_video_never_sends_late_feed_or_output():
    import asyncio
    import threading
    from unittest.mock import AsyncMock

    daemon = obs_daemon()
    entered, release = threading.Event(), threading.Event()
    daemon.context.request = AsyncMock()
    daemon.obs.start_stream.side_effect = lambda: (entered.set(), release.wait(5))

    async def exercise():
        first = asyncio.create_task(daemon.start_stream())
        assert await asyncio.to_thread(entered.wait, 2)
        queued = asyncio.create_task(daemon.set_video(720, 30))
        await asyncio.sleep(0.05)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        release.set()
        await first
        await asyncio.sleep(0.05)
        daemon.context.request.assert_not_awaited()
        daemon.obs.set_video.assert_not_called()

    try:
        asyncio.run(exercise())
    finally:
        release.set()


def test_cancelled_obs_video_during_feed_request_never_changes_output():
    import asyncio
    from unittest.mock import AsyncMock

    daemon = obs_daemon()

    async def exercise():
        entered = asyncio.Event()
        release = asyncio.Event()

        async def request(*args, **kwargs):
            entered.set()
            await release.wait()

        daemon.context.request = AsyncMock(side_effect=request)
        task = asyncio.create_task(daemon.set_video(720, 30))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await asyncio.sleep(0)
        daemon.obs.set_video.assert_not_called()
        await daemon.start_stream()
        daemon.obs.start_stream.assert_called_once()

    asyncio.run(exercise())


def test_obs_daemon_restarts_a_stream_before_twitchs_48_hour_cutoff():
    import asyncio

    daemon = obs_daemon({"twitch_restart_hours": 24})
    live = {"streaming": True, "recording": False, "stream_seconds": 24 * 3600 - 2}
    assert not daemon.restart_due(live)
    live["stream_seconds"] += 2
    assert daemon.restart_due(live)
    daemon.restart_task = SimpleNamespace(done=lambda: False)
    assert not daemon.restart_due(live)
    daemon.restart_task = None
    daemon.obs.status.side_effect = [
        {"streaming": True},
        {"streaming": False},
    ]

    asyncio.run(daemon.restart_stream(live))

    daemon.obs.stop_stream.assert_called_once()
    daemon.obs.start_stream.assert_called_once()
    assert daemon.context.notify.await_args.args[0].startswith(
        "🔁 Restarted the stream after 24 hours"
    )
    daemon.context.config["twitch_restart_hours"] = 0
    assert not daemon.restart_due(live)


def test_obs_daemon_stops_a_stream_after_ten_minutes_without_signal():
    import asyncio
    import time

    uns = SimpleNamespace(ssim_scores=[("elgato_no_signal", 0.99), ("home", 0.2)])
    daemon = obs_daemon({}, uns)
    live = {"streaming": True}

    assert not daemon.no_signal_due(live, 0, True)
    assert not daemon.no_signal_due(live, 599, True)
    uns.ssim_scores = [("bdsp_run", 0.95)]
    assert not daemon.no_signal_due(live, 600, False)
    uns.ssim_scores = [("elgato_no_signal", 0.99)]
    assert not daemon.no_signal_due(live, 700, True)
    assert not daemon.no_signal_due({"streaming": False}, 1000, True)
    assert not daemon.no_signal_due(live, 1100, True)
    assert daemon.no_signal_due(live, 1700, True)

    daemon.no_signal_since = time.monotonic() - 600
    asyncio.run(daemon.stop_for_no_signal())

    daemon.obs.stop_stream.assert_called_once()
    assert daemon.no_signal_since is None
    assert daemon.context.notify.await_args.args[0].startswith(
        "⏹️ Stopped the stream: no capture signal"
    )
    daemon.context.config["twitch_no_signal_stop_minutes"] = 0
    assert not daemon.no_signal_due(live, 5000, True)


def test_cancelled_output_requests_never_run_later_or_overlap():
    import asyncio
    import threading

    daemon = obs_daemon()
    entered = threading.Event()
    release = threading.Event()
    stopped = threading.Event()

    def blocked_start():
        entered.set()
        assert release.wait(5)

    daemon.obs.start_stream.side_effect = blocked_start
    daemon.obs.stop_stream.side_effect = stopped.set

    async def exercise():
        first = asyncio.create_task(daemon.start_stream())
        assert await asyncio.to_thread(entered.wait, 2)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        queued = asyncio.create_task(daemon.stop_stream())
        await asyncio.sleep(0.05)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        assert not stopped.is_set()
        release.set()
        await asyncio.sleep(0.1)
        assert not stopped.is_set()
        await daemon.stop_stream()
        assert stopped.is_set()

    try:
        asyncio.run(exercise())
    finally:
        release.set()


def test_cancelled_output_queued_in_executor_never_starts():
    import asyncio
    import threading
    from concurrent.futures import ThreadPoolExecutor

    daemon = obs_daemon()
    entered = threading.Event()
    release = threading.Event()

    def occupy_executor():
        entered.set()
        assert release.wait(5)

    async def exercise():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        busy = loop.run_in_executor(None, occupy_executor)
        while not entered.is_set():
            await asyncio.sleep(0.01)
        queued = asyncio.create_task(daemon.stop_stream())
        await asyncio.sleep(0.05)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        release.set()
        await busy
        while daemon._output_worker is not None:
            await asyncio.sleep(0.01)
        daemon.obs.stop_stream.assert_not_called()
        await daemon.stop_stream()
        daemon.obs.stop_stream.assert_called_once()

    try:
        asyncio.run(exercise())
    finally:
        release.set()


@pytest.mark.parametrize("cancel", [True, False])
def test_stuck_output_degrades_until_worker_actually_finishes(monkeypatch, cancel):
    import asyncio
    import threading

    from cynthia_obs import daemon as obs_module
    from cynthia_obs.control import OBSError

    monkeypatch.setattr(obs_module, "OUTPUT_WORKER_TIMEOUT_SECONDS", 0.1)
    daemon = obs_daemon()
    entered = threading.Event()
    release = threading.Event()

    def blocked_start():
        entered.set()
        assert release.wait(5)

    daemon.obs.start_stream.side_effect = blocked_start

    async def exercise():
        active = asyncio.create_task(daemon.start_stream())
        assert await asyncio.to_thread(entered.wait, 2)
        if cancel:
            active.cancel()
            with pytest.raises(asyncio.CancelledError):
                await active
            await asyncio.sleep(0.15)
        else:
            with pytest.raises(OBSError, match="outcome may be uncertain"):
                await active
        with pytest.raises(OBSError, match="stuck"):
            await daemon.stop_stream()
        daemon.obs.stop_stream.assert_not_called()
        release.set()
        while daemon._output_worker is not None:
            await asyncio.sleep(0.01)
        await daemon.stop_stream()
        daemon.obs.stop_stream.assert_called_once()

    try:
        asyncio.run(exercise())
    finally:
        release.set()


def test_obs_daemon_propagates_poll_failure(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    monkeypatch.setattr("cynthia_obs.daemon.OBS_STARTUP_GRACE_SECONDS", 0)
    daemon = obs_daemon()
    daemon.ns = SimpleNamespace(run=True)
    daemon.was_connected = False
    daemon.last_status = None
    daemon.status = AsyncMock(
        return_value={"streaming": True, "recording": False, "stream_seconds": 0}
    )
    daemon._set_active = AsyncMock()
    daemon.apply_layout = AsyncMock(side_effect=PermissionError("layout unreadable"))

    async def wait():
        await asyncio.Event().wait()

    daemon._sample_loop = wait
    daemon._overlay_loop = wait
    daemon.restart_task = None
    with pytest.raises(PermissionError, match="layout unreadable"):
        asyncio.run(asyncio.wait_for(daemon.run(), timeout=1))


def test_obs_service_initializes_in_child_and_serves_ready_config_and_status(
    monkeypatch,
):
    import asyncio
    import os
    import tempfile
    import time
    from multiprocessing import Manager
    from pathlib import Path
    from types import SimpleNamespace

    from cynthia.utils.config import Config
    from cynthia.utils.ipc import Client, DaemonUnavailable
    from cynthia.utils.namespace import Namespace

    from cynthia_obs import daemon as obs_module
    from cynthia_obs.daemon import OBSDaemon

    manager = Manager()
    closed = manager.dict()
    shared = manager.dict()
    socket_dir = tempfile.TemporaryDirectory(prefix="obs-test-")
    socket_path = Path(socket_dir.name) / "service.sock"
    bot_path = Path(socket_dir.name) / "bot.sock"

    class FakeOBSControl:
        @classmethod
        def from_context(cls, env, config):
            return cls()

        def status(self):
            return {
                "owner_pid": os.getpid(),
                "streaming": True,
                "reconnecting": False,
                "stream_seconds": 0,
                "congestion": 0.0,
                "skipped_frames": 0,
                "total_frames": 0,
                "bytes": 0,
                "recording": False,
                "paused": False,
                "record_seconds": 0,
            }

        def call(self, operation, source):
            assert (operation, source) == (
                "get_media_input_status",
                "Cynthia Feed",
            )
            return SimpleNamespace(
                media_state="OBS_MEDIA_STATE_PLAYING", media_cursor=1
            )

        def source_screenshot(self, source, width, height, image_format):
            assert (source, width, height, image_format) == (
                "Cynthia Feed",
                960,
                540,
                "jpg",
            )
            shared["overlay_started"] = os.getpid()
            time.sleep(2)
            shared["overlay_finished"] = os.getpid()
            return b"not an image"

        def set_video(self, height, fps):
            pass

        def apply_layout(self, panes, web_port, feed_port, pane_ports):
            return len(panes)

        def close(self):
            closed["pid"] = os.getpid()

    monkeypatch.setattr(obs_module, "OBSControl", FakeOBSControl)
    context = SimpleNamespace(
        config=Config({"obs": {"auto_sync": True}}),
        env=Namespace({}),
        args=Namespace({}),
        drive_path=None,
    )
    dman = SimpleNamespace(
        context=context,
        uns=manager.Namespace(),
        pending_state={},
        namespaces={},
        endpoints={"Bot": str(bot_path), "OBSDaemon": str(socket_path)},
        resources={},
    )
    service = OBSDaemon(dman)
    client = Client(dman.endpoints, backoff=0.05)

    async def exercise():
        deadline = asyncio.get_running_loop().time() + 10
        while True:
            try:
                ready = await client.request("OBSDaemon", "ready", timeout=2)
                break
            except DaemonUnavailable:
                if not service.process.is_alive():
                    raise RuntimeError(
                        f"OBS service child exited with {service.process.exitcode}"
                    )
                if asyncio.get_running_loop().time() >= deadline:
                    raise TimeoutError("OBS service did not become ready")
                await asyncio.sleep(0.05)
        assert ready == {"ready": True, "daemon": "OBSDaemon"}
        assert socket_path.exists()
        deadline = asyncio.get_running_loop().time() + 5
        while "overlay_started" not in shared:
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError("OBS overlay sampler didn't start")
            await asyncio.sleep(0.02)
        started = time.monotonic()
        status = await client.request("OBSDaemon", "status", timeout=1)
        assert time.monotonic() - started < 1
        assert "overlay_finished" not in shared
        assert status["owner_pid"] == service.process.pid
        configured = await client.request(
            "OBSDaemon",
            "configure",
            timeout=10,
            settings={"obs": {"auto_sync": False}},
            revision=3,
        )
        assert configured == {"revision": 3}
        assert await client.request("OBSDaemon", "status", timeout=10)

    try:
        asyncio.run(exercise())
    finally:
        service.ns.run = False
        service.process.join(10)
        if service.process.is_alive():
            service.process.terminate()
            service.process.join(5)
        closed_pid = closed.get("pid")
        socket_removed = not socket_path.exists()
        service.close()
        manager.shutdown()
        socket_path.unlink(missing_ok=True)
        bot_path.unlink(missing_ok=True)
        socket_dir.cleanup()

    assert not service.process.is_alive()
    assert closed_pid == service.process.pid
    assert socket_removed

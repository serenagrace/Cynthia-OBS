import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from cynthia.utils.config import Config
from host_support import cynthia_host, cynthia_ipc

from cynthia_obs.applications import change_obs_video


def test_obs_group_does_not_expose_legacy_process_command():
    from cynthia_obs.applications import obs

    assert obs.get_command("process") is None
    assert obs.get_command("record") is not None


def test_record_serializes_all_obs_requests_with_process_changes():
    from cynthia_obs.applications import obs_record

    async def run():
        lock = asyncio.Lock()
        calls = []

        @asynccontextmanager
        async def guarded_start(targets):
            assert targets == ("obs",)
            async with lock:
                yield

        async def request(peer, operation, **arguments):
            assert lock.locked()
            calls.append(operation)
            if operation == "status":
                return {"recording": False, "streaming": False}
            return {}

        client = SimpleNamespace(
            dman=SimpleNamespace(
                uns=SimpleNamespace(obs_height=1080, obs_fps=60),
                process_control=SimpleNamespace(guarded_start=guarded_start),
                request=request,
            )
        )
        sent, interaction = command_interaction(client)
        await obs_record.callback(interaction)
        assert calls == ["status", "prepare", "start_record"]
        assert "Recording at" in sent[0]

    asyncio.run(run())


def test_record_refuses_stopped_or_incomplete_process_controller():
    from cynthia_obs.applications import obs_record

    async def run():
        @asynccontextmanager
        async def stopped(targets):
            raise RuntimeError("Start obs before starting this operation.")
            yield

        for controller in (
            SimpleNamespace(guarded_start=stopped),
            SimpleNamespace(),
        ):
            request = AsyncMock()
            client = SimpleNamespace(
                dman=SimpleNamespace(process_control=controller, request=request)
            )
            sent, interaction = command_interaction(client)
            await obs_record.callback(interaction)
            request.assert_not_awaited()
            assert sent and ("Start obs" in sent[0] or "unavailable" in sent[0])

    asyncio.run(run())


def test_record_keeps_older_host_compatibility():
    from cynthia_obs.applications import obs_record

    async def run():
        async def request(peer, operation, **arguments):
            if operation == "status":
                return {"recording": True, "streaming": False}
            raise AssertionError("Unexpected OBS operation")

        client = SimpleNamespace(dman=SimpleNamespace(request=request))
        sent, interaction = command_interaction(client)
        await obs_record.callback(interaction)
        assert sent == ["OBS is already recording."]

    asyncio.run(run())


def test_record_and_real_process_stop_do_not_interleave(tmp_path):
    process_control = pytest.importorskip("cynthia.daemons.process_control")
    process_state = pytest.importorskip("cynthia.daemons.process_state")
    from cynthia_obs.applications import obs_record

    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()
        recording = False

        class Policy:
            PROCESS_TARGET = "obs"

            async def process_status(self):
                return {"running": True}

            async def process_stream_guard(self):
                return False

            async def process_can_stop(self):
                if recording:
                    raise RuntimeError("Recording is active.")

            async def process_stop(self):
                raise AssertionError("Should not stop during recording.")

        state = process_state.ProcessState(tmp_path / "process-state.json")
        controller = process_control.ProcessControl(
            SimpleNamespace(process_state=state, manager_policies={"obs": Policy()})
        )

        async def request(peer, operation, **arguments):
            nonlocal recording
            if operation == "status":
                entered.set()
                await release.wait()
                return {"recording": False, "streaming": False}
            if operation == "start_record":
                recording = True
            return {}

        client = SimpleNamespace(
            dman=SimpleNamespace(
                uns=SimpleNamespace(obs_height=1080, obs_fps=60),
                process_control=controller,
                request=request,
            )
        )
        sent, interaction = command_interaction(client)
        task = asyncio.create_task(obs_record.callback(interaction))
        await entered.wait()
        stop = asyncio.create_task(controller.stop("obs"))
        await asyncio.sleep(0)
        assert not stop.done()
        release.set()
        await task
        with pytest.raises(RuntimeError, match="Recording is active"):
            await stop
        assert not state.stopped
        assert "Recording at" in sent[0]

    asyncio.run(run())


def test_video_setting_uses_real_host_and_ipc(cynthia_host, cynthia_ipc):
    async def run():
        state = SimpleNamespace(obs_active=False, obs_height=1080, obs_fps=60)

        async def settings(obs_height):
            state.obs_height = obs_height
            return {}

        prepare = AsyncMock(return_value={})
        async with cynthia_host({"obs": {"height": 1080, "fps": 60}}) as bot:
            async with cynthia_ipc(
                bot,
                {
                    "OBSFeedDaemon": {"settings": settings},
                    "OBSDaemon": {"prepare": prepare},
                },
                state=state,
            ):
                interaction = SimpleNamespace(
                    client=bot,
                    response=SimpleNamespace(
                        defer=AsyncMock(), send_message=AsyncMock()
                    ),
                    followup=SimpleNamespace(send=AsyncMock()),
                )
                await change_obs_video(interaction, "obs_height", 720)
                assert bot.config.get("obs_height") == 720
                prepare.assert_awaited_once_with(height=720, fps=60)
                interaction.followup.send.assert_awaited_once()

    asyncio.run(run())


def test_obs_video_setting_applies_before_persistence_and_preparation():
    async def run():
        uns = SimpleNamespace(obs_active=False, obs_height=1080, obs_fps=60)

        async def request(peer, operation, **arguments):
            if peer == "OBSFeedDaemon":
                uns.obs_height = arguments["obs_height"]
            return {}

        client = SimpleNamespace(
            dman=SimpleNamespace(uns=uns, request=AsyncMock(side_effect=request)),
            config=Config({"obsfeed": {"height": 1080, "fps": 60}}),
        )
        interaction = SimpleNamespace(
            client=client,
            response=SimpleNamespace(defer=AsyncMock(), send_message=AsyncMock()),
            followup=SimpleNamespace(send=AsyncMock()),
        )
        await change_obs_video(interaction, "obs_height", 720)
        assert client.config.get("obs_height") == 720
        assert client.dman.request.await_count == 2
        client.dman.request.assert_any_await("OBSDaemon", "prepare", height=720, fps=60)
        uns.obs_active = True
        client.dman.request.reset_mock()
        await change_obs_video(interaction, "obs_height", 480)
        client.dman.request.assert_not_awaited()
        assert client.config.get("obs_height") == 720

    asyncio.run(run())


def command_interaction(client):
    """A fake interaction whose followup sends are collected in `sent`."""
    sent = []

    async def defer(**kwargs):
        pass

    async def send(content=None, **kwargs):
        sent.append(kwargs.get("embed") or content)

    return sent, SimpleNamespace(
        client=client,
        response=SimpleNamespace(defer=defer),
        followup=SimpleNamespace(send=send),
    )


def test_obs_show_embeds_the_screenshot_with_output_state():
    import asyncio

    from cynthia_obs.applications import obs_show

    status = {
        "streaming": True,
        "stream_seconds": 3723,
        "recording": False,
        "record_seconds": 0,
    }
    calls = []

    async def request(peer, operation, **arguments):
        calls.append((peer, operation, arguments))
        return {"screenshot": b"png", "status": status}[operation]

    client = SimpleNamespace(
        dman=SimpleNamespace(
            uns=SimpleNamespace(obs_height=1080, obs_fps=60), request=request
        ),
        config={},
    )
    files = []
    sent, inter = command_interaction(client)

    async def send(content=None, **kwargs):
        sent.append(kwargs.get("embed") or content)
        files.append(kwargs.get("file"))

    inter.followup.send = send
    asyncio.run(obs_show.callback(inter))

    embed = sent[0]
    assert embed.image.url == "attachment://obs.png"
    assert files[0].filename == "obs.png"
    assert {f.name: f.value for f in embed.fields} == {
        "Video mode": "1080p60",
        "Streaming": "🔴 1:02:03",
        "Recording": "No",
    }
    assert [operation for _, operation, _ in calls] == ["screenshot", "status"]


def test_obs_video_command_updates_shared_snapshot_through_service():
    import asyncio

    from cynthia_obs.applications import change_obs_video

    uns = SimpleNamespace(obs_active=False, obs_height=1080, obs_fps=60)

    class Config(dict):
        def set(self, key, value):
            self[key] = value

    config = Config(obs_height=1080, obs_fps=60)
    calls = []

    async def request(peer, operation, **arguments):
        if peer == "OBSFeedDaemon":
            assert operation == "settings"
            assert arguments == {"obs_height": 720}
            uns.obs_height = arguments["obs_height"]
            calls.append(operation)
            return {}
        assert peer == "OBSDaemon"
        assert operation == "prepare"
        assert uns.obs_height == 720
        assert arguments == {"height": 720, "fps": 60}
        calls.append(operation)
        uns.obs_height = arguments["height"]
        uns.obs_fps = arguments["fps"]
        return 2

    sent = []

    async def send(content, **kwargs):
        sent.append(content)

    interaction = SimpleNamespace(
        client=SimpleNamespace(
            dman=SimpleNamespace(uns=uns, request=request), config=config
        ),
        response=SimpleNamespace(defer=lambda **kwargs: asyncio.sleep(0)),
        followup=SimpleNamespace(send=send),
    )

    asyncio.run(change_obs_video(interaction, "obs_height", 720))

    assert calls == ["settings", "prepare"]
    assert uns.obs_height == 720
    assert config["obs_height"] == 720
    assert "Applied to OBS." in sent[0]

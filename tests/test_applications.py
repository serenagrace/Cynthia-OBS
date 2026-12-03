import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cynthia.utils.config import Config
from host_support import cynthia_host, cynthia_ipc

from cynthia_obs.applications import change_obs_video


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

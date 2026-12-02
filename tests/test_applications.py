import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cynthia.utils.config import Config

from cynthia_obs.applications import change_obs_video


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

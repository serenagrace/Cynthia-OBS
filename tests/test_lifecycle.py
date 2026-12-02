import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from cynthia.utils.ipc import DaemonUnavailable

from cynthia_obs.lifecycle import stop_stream


def test_shutdown_skips_absent_obs_and_propagates_ipc_failure():
    request = AsyncMock(side_effect=DaemonUnavailable("offline"))
    manager = SimpleNamespace(loaded_daemons={}, request=request)
    asyncio.run(stop_stream(SimpleNamespace(dman=manager)))
    request.assert_not_awaited()
    manager.loaded_daemons["OBSDaemon"] = object()
    with pytest.raises(DaemonUnavailable):
        asyncio.run(stop_stream(SimpleNamespace(dman=manager)))
    request.assert_awaited_once_with("OBSDaemon", "end_stream", timeout=30)

from pathlib import Path

import pytest
from cynthia.plugins import Plugin, PluginManager, read_manifest


@pytest.fixture
def obs_registry():
    manager = PluginManager()
    manager.active["cynthia-obs"] = read_manifest(
        Path(__file__).resolve().parents[1], Plugin("cynthia-obs", "")
    )
    return manager.settings_registry()

from types import SimpleNamespace

import pytest
from obsws_python.error import OBSSDKRequestError

from cynthia_obs.guardian.guardian_obs import (
    BACKGROUND,
    BRB_SCENE,
    LABEL,
    GuardianOBS,
    UnsafeScene,
)
from cynthia_obs.guardian.guardian_state import GuardianState


class FakeOBS:
    def __init__(self):
        self.current = "Live"
        self.streaming = True
        self.muted = {"Microphone": False, "Already muted": True}
        self.items = [
            {"sourceName": BACKGROUND, "sceneItemEnabled": True, "sceneItemId": 1},
            {"sourceName": LABEL, "sceneItemEnabled": True, "sceneItemId": 2},
        ]
        self.kinds = {BACKGROUND: "color_source_v3", LABEL: "text_ft2_source_v2"}
        self.settings = {
            BACKGROUND: {"color": 0xFF180F19, "width": 1920, "height": 1080},
            LABEL: {"text": "Be right back"},
        }
        self.transform = {
            "positionX": 0,
            "positionY": 0,
            "rotation": 0,
            "scaleX": 1,
            "scaleY": 1,
            "alignment": 5,
            "boundsType": "OBS_BOUNDS_NONE",
            "cropLeft": 0,
            "cropRight": 0,
            "cropTop": 0,
            "cropBottom": 0,
        }
        self.filters = {}
        self.changes = []
        self.fail = None
        self.scenes = [BRB_SCENE]

    def check(self, operation):
        if self.fail == operation:
            if operation == "status":
                raise ConnectionError("secret must not leak")
            raise RuntimeError("secret must not leak")

    def get_scene_list(self):
        self.check("scene_list")
        return SimpleNamespace(scenes=[{"sceneName": name} for name in self.scenes])

    def create_scene(self, name):
        self.scenes.append(name)

    def create_input(self, scene, name, kind, settings, enabled):
        item_id = len(self.items) + 1
        self.items.append(
            {"sourceName": name, "sceneItemEnabled": enabled, "sceneItemId": item_id}
        )
        self.kinds[name] = kind
        self.settings[name] = settings
        return SimpleNamespace(scene_item_id=item_id)

    def set_scene_item_transform(self, scene, item_id, transform):
        pass

    def get_scene_item_list(self, name):
        return SimpleNamespace(scene_items=self.items)

    def get_scene_item_transform(self, name, item_id):
        return SimpleNamespace(scene_item_transform=self.transform)

    def get_video_settings(self):
        return SimpleNamespace(base_width=1920, base_height=1080)

    def get_source_filter_list(self, name):
        return SimpleNamespace(filters=self.filters.get(name, []))

    def get_input_settings(self, name):
        return SimpleNamespace(
            input_kind=self.kinds[name], input_settings=self.settings[name]
        )

    def get_current_program_scene(self):
        return SimpleNamespace(current_program_scene_name=self.current)

    def set_current_program_scene(self, name):
        self.check("scene")
        self.current = name
        self.changes.append(("scene", name))

    def get_input_list(self):
        self.check("inputs")
        return SimpleNamespace(
            inputs=[{"inputName": name} for name in (*self.muted, *self.kinds)]
        )

    def get_input_mute(self, name):
        self.check("get_mute")
        if name not in self.muted:
            raise OBSSDKRequestError(
                "GetInputMute", 604, "Input does not support audio"
            )
        return SimpleNamespace(input_muted=self.muted[name])

    def set_input_mute(self, name, value):
        self.check("mute")
        self.muted[name] = value
        self.changes.append(("mute", name, value))

    def get_stream_status(self):
        self.check("status")
        return SimpleNamespace(output_active=self.streaming)

    def start_stream(self):
        self.check("start")
        self.streaming = True
        self.changes.append(("start",))

    def stop_stream(self):
        self.check("stop")
        self.streaming = False
        self.changes.append(("stop",))

    def disconnect(self):
        pass


def test_guardian_mutes_before_brb_and_conservatively_retains_mutes(tmp_path):
    client = FakeOBS()
    state = GuardianState(tmp_path / "state.json")
    obs = GuardianOBS(client, state)
    obs.enter_brb(10)
    assert client.changes == [("mute", "Microphone", True), ("scene", BRB_SCENE)]
    assert GuardianState(state.path).data["brb"]["previous_scene"] == "Live"
    # Owner can unmute and re-mute between polls; ownership is unprovable.
    client.muted["Microphone"] = False
    client.muted["Microphone"] = True
    assert obs.restore() == "scene_review"
    assert client.current == BRB_SCENE
    assert state.data["stream_scene_review"] == "Live"
    assert client.muted == {"Microphone": True, "Already muted": True}
    assert state.data["brb"] is None


def test_guardian_does_not_restore_manually_changed_scene(tmp_path):
    client = FakeOBS()
    obs = GuardianOBS(client, GuardianState(tmp_path / "state.json"))
    obs.enter_brb(10)
    client.current = "Owner scene"
    assert obs.restore() == "released"
    assert client.current == "Owner scene"


def test_guardian_creates_its_static_scene(tmp_path):
    client = FakeOBS()
    client.scenes = []
    client.items = []
    client.kinds = {}
    client.settings = {}
    obs = GuardianOBS(client, GuardianState(tmp_path / "state.json"))
    obs.enter_brb(10)
    assert client.current == BRB_SCENE
    assert set(client.kinds) == {BACKGROUND, LABEL}


@pytest.mark.parametrize("code", [500, 604])
def test_unknown_audio_error_is_not_treated_as_non_audio(tmp_path, code):
    client = FakeOBS()

    def fail(name):
        raise OBSSDKRequestError("GetInputMute", code, "failed")

    client.get_input_mute = fail
    obs = GuardianOBS(client, GuardianState(tmp_path / "state.json"))
    with pytest.raises(OBSSDKRequestError):
        obs.enter_brb(10)
    assert not client.changes


@pytest.mark.parametrize(
    "corrupt", ["extra", "duplicate", "filter", "background", "crop", "text"]
)
def test_guardian_refuses_unsafe_existing_scene(tmp_path, corrupt):
    client = FakeOBS()
    if corrupt == "extra":
        client.items.append({"sourceName": "Capture", "sceneItemEnabled": True})
    elif corrupt == "duplicate":
        client.items.append(client.items[0].copy())
    elif corrupt == "filter":
        client.filters[BRB_SCENE] = ["filter"]
    elif corrupt == "background":
        client.settings[BACKGROUND]["color"] = 0
    elif corrupt == "crop":
        client.transform["cropLeft"] = 1
    else:
        client.settings[LABEL]["from_file"] = True
    obs = GuardianOBS(client, GuardianState(tmp_path / "state.json"))
    with pytest.raises(UnsafeScene):
        obs.enter_brb(10)
    assert not client.changes

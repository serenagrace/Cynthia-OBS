import json

import pytest

from cynthia_obs.guardian.guardian_policy import StreamGuard
from cynthia_obs.guardian.guardian_state import GuardianState, StateError


def test_guard_waits_then_brbs_and_stops_after_five_minutes():
    guard = StreamGuard()
    observe = lambda t: guard.observe(
        t, streaming=True, healthy=False, scene="Live", brb_scene="BRB"
    )
    assert observe(0) is None
    assert observe(9.9) is None
    assert observe(10) == "brb"
    assert observe(11) == "brb"
    guard.entered_brb(11, "Live")
    assert observe(310) is None
    assert observe(311) == "stop"


def test_guard_recovery_respects_manual_scene_changes():
    guard = StreamGuard(failed_at=0, brb_at=10, previous_scene="Live")
    assert (
        guard.observe(11, streaming=True, healthy=True, scene="BRB", brb_scene="BRB")
        == "restore"
    )
    assert (
        guard.observe(11, streaming=True, healthy=True, scene="Other", brb_scene="BRB")
        == "release"
    )


def test_guard_never_starts_an_offline_stream():
    guard = StreamGuard()
    assert (
        guard.observe(
            100, streaming=False, healthy=False, scene="Live", brb_scene="BRB"
        )
        is None
    )


def test_automatic_reboot_limit_survives_restart_and_backward_clock(tmp_path):
    path = tmp_path / "state.json"
    state = GuardianState(path)
    assert state.reserve_automatic_reboot(10000)
    state = GuardianState(path)
    assert not state.reserve_automatic_reboot(9999)
    assert not state.reserve_automatic_reboot(13599)
    assert state.reserve_automatic_reboot(13600)


def test_corrupt_guardian_state_fails_closed(tmp_path):
    path = tmp_path / "state.json"
    path.write_text('{"last_auto_reboot": "invalid"}')
    with pytest.raises(StateError):
        GuardianState(path)
    assert json.loads(path.read_text()) == {"last_auto_reboot": "invalid"}

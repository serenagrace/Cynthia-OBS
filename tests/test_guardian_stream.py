from threading import Timer
from types import SimpleNamespace

from obsws_python.error import OBSSDKError, OBSSDKRequestError
from test_guardian_obs import FakeOBS

from cynthia_obs.guardian.guardian_obs import BRB_SCENE
from cynthia_obs.guardian.guardian_state import GuardianState
from cynthia_obs.guardian.guardian_stream import StreamGuardian


def setup_guard(tmp_path, **fields):
    state = GuardianState(tmp_path / "state.json")
    if fields:
        state.update(**fields)
    obs = FakeOBS()
    terminated = []
    guard = StreamGuardian(state, lambda: obs, lambda: terminated.append(True))
    return guard, state, obs, terminated


def test_failure_brb_recovery_and_timeout(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path)
    assert guard.tick(now=1000, healthy=False)["status"] == "live"
    assert guard.tick(now=1009, healthy=False)["status"] == "live"
    assert guard.tick(now=1010, healthy=False)["action"] == "entered"
    assert state.data["brb"]["at"] == 1010
    assert guard.tick(now=1309, healthy=False)["status"] == "brb"
    assert guard.tick(now=1310, healthy=False)["action"] == "stopped"
    assert not obs.streaming and not state.data["stream_live_intent"] and not terminated


def test_restart_reconciles_brb_and_manual_scene(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=1000, healthy=False)
    guard.tick(now=1010, healthy=False)
    obs.current = "Owner"
    guard = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert guard.tick(now=1020, healthy=True)["action"] == "released"
    assert obs.current == "Owner" and obs.muted["Microphone"] and not terminated


def test_unknown_health_does_not_count_or_restore(tmp_path):
    guard, _, obs, _ = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=109, healthy=None)
    assert guard.tick(now=110, healthy=False)["status"] == "live"
    assert guard.tick(now=120, healthy=False)["status"] == "brb"
    assert guard.tick(now=121, healthy=None)["status"] == "brb"
    assert obs.current == BRB_SCENE


def test_manual_unmute_is_remuted_during_brb(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.muted["Microphone"] = False
    result = guard.tick(now=111, healthy=False)
    assert result["status"] == "brb" and "Microphone" in result["audio_review"]
    assert obs.muted["Microphone"] and not terminated


def test_manual_scene_change_while_unhealthy_stops_supervised_unit(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.current = "Owner"
    assert guard.tick(now=111, healthy=False)["action"] == "terminate_obs"
    assert terminated == [True]


def test_unavailable_obs_fails_closed_without_leaking_error(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)
    obs.fail = "status"
    result = guard.tick(now=100, healthy=True)
    assert result == {"status": "unknown", "action": "obs_retry"}
    assert guard.tick(now=109, healthy=True)["action"] == "obs_retry"
    assert guard.tick(now=110, healthy=True) == {
        "status": "unsafe",
        "action": "terminate_obs",
        "reason": "obs_unavailable",
    }
    assert terminated == [True]


def test_resume_only_confirmed_intent_and_pending(tmp_path):
    guard, state, obs, _ = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    assert guard.tick(now=100, healthy=False, resume=True)["action"] == "resumed"
    assert obs.changes.index(("scene", BRB_SCENE)) < obs.changes.index(("start",))
    assert state.data["stream_resume_pending"] is False
    result = guard.tick(now=101, healthy=True)
    assert result["action"] == "scene_review" and result["scene_review"] == "Live"
    assert obs.current == BRB_SCENE and obs.muted["Microphone"]


def test_resume_refused_without_confirmed_intent(tmp_path):
    guard, state, obs, _ = setup_guard(tmp_path, stream_resume_pending=True)
    obs.streaming = False
    assert guard.tick(now=100, healthy=True, resume=True)["action"] == "resume_refused"
    assert not state.data["stream_resume_pending"] and not obs.changes


def test_offline_manual_stop_never_restarts(tmp_path):
    guard, state, obs, _ = setup_guard(tmp_path)
    guard.tick(now=1, healthy=True)
    obs.streaming = False
    guard.tick(now=2, healthy=True, resume=True)
    assert state.data["stream_live_intent"] is False
    assert guard.tick(now=3, healthy=True, resume=True)["status"] == "offline"
    assert ("start",) not in obs.changes


def test_interrupted_start_is_not_replayed(tmp_path):
    guard, state, obs, _ = setup_guard(
        tmp_path,
        stream_live_intent=True,
        stream_resume_pending=True,
        stream_start_pending=True,
    )
    obs.streaming = False
    assert (
        guard.tick(now=100, healthy=False, resume=True)["action"]
        == "resume_interrupted"
    )
    assert not state.data["stream_live_intent"] and not obs.changes


def test_start_reply_lost_is_not_replayed(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False

    def start_then_disconnect():
        obs.streaming = True
        obs.changes.append(("start",))
        raise RuntimeError("reply lost")

    obs.start_stream = start_then_disconnect
    assert guard.tick(now=100, healthy=False, resume=True)["action"] == "terminate_obs"
    assert state.data["stream_start_pending"] is True
    assert terminated == [True]
    guard = StreamGuardian(GuardianState(state.path), lambda: obs, lambda: None)
    assert (
        guard.tick(now=101, healthy=False, resume=True)["action"] == "resume_reconciled"
    )
    assert obs.changes.count(("start",)) == 1


def test_restart_of_interrupted_entry_fails_closed(tmp_path):
    guard, _, obs, terminated = setup_guard(
        tmp_path,
        stream_live_intent=True,
        brb={"previous_scene": "Live", "at": 100, "phase": "entering"},
    )
    assert guard.tick(now=101, healthy=False)["action"] == "terminate_obs"
    assert terminated == [True]


def test_shutdown_stops_live_stream_and_revokes_intent(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    assert guard.tick(now=100, healthy=True, shutdown=True) == {
        "status": "offline",
        "action": "stopped",
    }
    assert not obs.streaming and obs.changes == [("stop",)] and not terminated
    assert (
        not state.data["stream_live_intent"] and not state.data["stream_resume_pending"]
    )


def test_shutdown_offline_does_not_issue_stop(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path, stream_live_intent=True)
    obs.streaming = False
    assert guard.tick(now=100, healthy=True, shutdown=True)["status"] == "offline"
    assert not state.data["stream_live_intent"] and not obs.changes and not terminated


def test_shutdown_unavailable_obs_terminates_service(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path, stream_live_intent=True)
    obs.fail = "status"
    assert guard.tick(now=100, healthy=True, shutdown=True)["action"] == "obs_retry"
    assert state.data["stream_live_intent"] is False
    assert guard.tick(now=110, healthy=True, shutdown=True)["action"] == "terminate_obs"
    assert terminated == [True]


def test_observation_outage_survives_restart_and_recovery_resets_timer(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path)
    obs.fail = "status"
    assert guard.tick(now=100, healthy=True)["action"] == "obs_retry"
    guard = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert guard.tick(now=109, healthy=True)["action"] == "obs_retry"
    obs.fail = None
    assert guard.tick(now=109.5, healthy=True)["status"] == "live"
    obs.fail = "status"
    assert guard.tick(now=110, healthy=True)["action"] == "obs_retry"
    assert guard.tick(now=120, healthy=True)["action"] == "terminate_obs"
    assert terminated == [True]


def test_connection_factory_outage_retries_without_claiming_safety(tmp_path):
    state = GuardianState(tmp_path / "state.json")
    terminated = []

    def unavailable():
        raise OSError("no websocket")

    guard = StreamGuardian(state, unavailable, lambda: terminated.append(True))
    assert guard.tick(now=100, healthy=True)["status"] == "unknown"
    assert guard.tick(now=110, healthy=True)["action"] == "terminate_obs"
    assert terminated == [True]


def test_authorized_boot_resume_waits_120_seconds_for_obs(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    obs.fail = "status"
    assert guard.tick(now=100, healthy=True, resume=True)["action"] == "obs_retry"
    restarted = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert restarted.tick(now=219, healthy=True, resume=True)["action"] == "obs_retry"
    assert (
        restarted.tick(now=220, healthy=True, resume=True)["reason"]
        == "obs_unavailable"
    )
    assert terminated == [True]


def test_boot_resume_can_start_after_a_long_startup(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    obs.fail = "status"
    assert guard.tick(now=100, healthy=False, resume=True)["action"] == "obs_retry"
    obs.fail = None
    assert guard.tick(now=119, healthy=False, resume=True)["action"] == "resumed"
    assert not state.data["stream_resume_pending"] and not terminated


def test_start_outcome_uncertain_does_not_get_startup_grace(tmp_path):
    guard, _, obs, terminated = setup_guard(
        tmp_path,
        stream_live_intent=True,
        stream_resume_pending=True,
        stream_start_pending=True,
    )
    obs.fail = "status"
    result = guard.tick(now=100, healthy=False, resume=True)
    assert result["reason"] == "obs_mutation_uncertain" and terminated == [True]


def test_unsafe_brb_configuration_is_not_reported_as_obs_unavailable(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)
    obs.items.append({"sourceName": "Capture", "sceneItemEnabled": True})
    guard.tick(now=100, healthy=False)
    result = guard.tick(now=110, healthy=False)
    assert result["reason"] == "unsafe_configuration"
    assert result["action"] == "terminate_obs" and terminated == [True]


def test_unsafe_brb_configuration_refuses_offline_resume_with_reason(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    obs.items.append({"sourceName": "Capture", "sceneItemEnabled": True})
    result = guard.tick(now=100, healthy=False, resume=True)
    assert result["action"] == "resume_refused"
    assert result["reason"] == "unsafe_configuration"
    assert not state.data["stream_resume_pending"] and not terminated


def test_obs_auth_error_is_not_reported_as_service_unavailable(tmp_path):
    state = GuardianState(tmp_path / "state.json")
    terminated = []

    def bad_auth():
        raise OBSSDKError("secret must not leak")

    guard = StreamGuardian(state, bad_auth, lambda: terminated.append(True))
    result = guard.tick(now=100, healthy=True)
    assert result == {
        "status": "unsafe",
        "action": "terminate_obs",
        "reason": "obs_control_error",
    }
    assert terminated == [True]


def test_shutdown_unconfirmed_stop_is_not_replayed_after_restart(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path, stream_live_intent=True)

    def unconfirmed_stop():
        obs.changes.append(("stop",))
        raise RuntimeError("reply lost")

    obs.stop_stream = unconfirmed_stop
    assert guard.tick(now=100, healthy=True, shutdown=True)["action"] == "terminate_obs"
    assert state.data["stream_live_intent"] is False
    guard = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert guard.tick(now=101, healthy=True, shutdown=True)["action"] == "terminate_obs"
    assert obs.changes == [("stop",)] and terminated == [True, True]


def test_shutdown_stop_marker_prevents_normal_tick_reinstating_live_intent(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=False, stream_stop_pending=True
    )
    assert guard.tick(now=100, healthy=True)["action"] == "terminate_obs"
    assert state.data["stream_live_intent"] is False
    assert not obs.changes and terminated == [True]


def test_shutdown_does_not_repeat_interrupted_brb_timeout_stop(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path,
        stream_live_intent=False,
        brb={"previous_scene": "Live", "at": 100, "phase": "stopping"},
    )
    assert (
        guard.tick(now=500, healthy=False, shutdown=True)["action"] == "terminate_obs"
    )
    assert state.data["stream_live_intent"] is False
    assert not obs.changes and terminated == [True]


def test_shutdown_stop_reply_with_unconfirmed_status_falls_back_immediately(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path, stream_live_intent=True)

    def stop_without_effect():
        obs.changes.append(("stop",))

    obs.stop_stream = stop_without_effect
    assert guard.tick(now=100, healthy=True, shutdown=True)["action"] == "terminate_obs"
    assert state.data["stream_stop_pending"] is True
    assert obs.changes == [("stop",)] and terminated == [True]


def test_other_604_audio_error_fails_closed(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)

    def invalid_state(name):
        raise OBSSDKRequestError("GetInputMute", 604, "unrelated invalid state")

    obs.get_input_mute = invalid_state
    guard.tick(now=100, healthy=False)
    assert guard.tick(now=110, healthy=False)["action"] == "terminate_obs"
    assert not obs.changes and terminated == [True]


def test_shutdown_unconfirmed_stop_then_offline_reconciles(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path, stream_live_intent=True)

    def stop_then_disconnect():
        obs.streaming = False
        obs.changes.append(("stop",))
        raise RuntimeError("reply lost")

    obs.stop_stream = stop_then_disconnect
    assert guard.tick(now=100, healthy=True, shutdown=True)["action"] == "terminate_obs"
    guard = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert guard.tick(now=101, healthy=True, shutdown=True)["status"] == "offline"
    assert obs.changes == [("stop",)] and terminated == [True]


def test_failure_timer_survives_worker_restart(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    restarted = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: terminated.append(True)
    )
    assert restarted.tick(now=110, healthy=False)["action"] == "entered"
    assert not terminated


def test_stop_uncertainty_never_replayed_or_reinstates_live_intent(tmp_path):
    guard, state, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.fail = "stop"
    assert guard.tick(now=410, healthy=False)["action"] == "terminate_obs"
    assert state.data["stream_live_intent"] is False
    obs.fail = None
    assert (
        guard.tick(now=411, healthy=False)["action"] == "termination_already_requested"
    )
    assert state.data["stream_live_intent"] is False and ("stop",) not in obs.changes
    assert len(terminated) == 1


def test_insecure_resume_refused_without_start(tmp_path):
    guard, state, obs, terminated = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    obs.fail = "mute"
    assert guard.tick(now=100, healthy=False, resume=True)["action"] == "resume_refused"
    assert (
        not state.data["stream_resume_pending"] and not state.data["stream_live_intent"]
    )
    assert ("start",) not in obs.changes and not terminated


def test_new_unmuted_input_during_brb_is_muted_and_reported(tmp_path):
    guard, _, obs, terminated = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.muted["New input"] = False
    result = guard.tick(now=111, healthy=False)
    assert result["status"] == "brb" and "New input" in result["audio_review"]
    assert obs.muted["New input"] and not terminated


def test_interrupted_restore_is_not_replayed(tmp_path):
    guard, _, obs, _ = setup_guard(
        tmp_path,
        stream_live_intent=True,
        brb={"previous_scene": "Live", "at": 100, "phase": "restoring"},
    )
    obs.current = BRB_SCENE
    obs.muted = {"Microphone": True}
    assert guard.tick(now=101, healthy=True)["action"] == "restore_interrupted"
    assert obs.current == BRB_SCENE and not obs.changes


def test_pending_resume_waits_for_explicit_request(tmp_path):
    guard, state, obs, _ = setup_guard(
        tmp_path, stream_live_intent=True, stream_resume_pending=True
    )
    obs.streaming = False
    assert guard.tick(now=100, healthy=True, resume=False)["action"] == "resume_pending"
    assert state.data["stream_resume_pending"] is True
    assert guard.tick(now=101, healthy=True, resume=True)["action"] == "resumed"


def test_backward_clock_in_brb_stops_instead_of_waiting_forever(tmp_path):
    guard, _, obs, _ = setup_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    assert guard.tick(now=109, healthy=False)["action"] == "stopped"
    assert not obs.streaming


class FakeEvents:
    def __init__(self):
        self.base_client = SimpleNamespace(subs=12)
        self.worker = self
        self.callback = self
        self.alive = True
        self.handlers = {}

    def is_alive(self):
        return self.alive

    def register(self, handlers):
        for handler in handlers:
            self.handlers[handler.__name__] = handler

    def emit(self, name, muted):
        self.handlers["on_input_mute_state_changed"](
            SimpleNamespace(input_name=name, input_muted=muted)
        )

    def emit_scene(self, scene):
        self.handlers["on_current_program_scene_changed"](
            SimpleNamespace(scene_name=scene)
        )

    def disconnect(self):
        self.alive = False


def setup_monitored_guard(tmp_path):
    state = GuardianState(tmp_path / "state.json")
    obs = FakeOBS()
    events = []
    terminated = []

    def factory():
        event = FakeEvents()
        events.append(event)
        return event

    set_mute = obs.set_input_mute

    def set_and_emit(name, value):
        set_mute(name, value)
        if events and events[-1].alive:
            events[-1].emit(name, value)

    obs.set_input_mute = set_and_emit
    set_scene = obs.set_current_program_scene

    def scene_and_emit(name):
        set_scene(name)
        if events and events[-1].alive:
            events[-1].emit_scene(name)

    obs.set_current_program_scene = scene_and_emit
    guard = StreamGuardian(state, lambda: obs, lambda: terminated.append(True), factory)
    return guard, state, obs, events, terminated, factory


def test_event_subscription_and_correlated_own_changes_restore(tmp_path):
    guard, state, obs, events, terminated, _ = setup_monitored_guard(tmp_path)
    get_mute = obs.get_input_mute

    def check_subscribed(name):
        assert events and "on_input_mute_state_changed" in events[-1].handlers
        return get_mute(name)

    obs.get_input_mute = check_subscribed
    guard.tick(now=100, healthy=False)
    result = guard.tick(now=110, healthy=False)
    audio = state.data["brb"]["audio"]
    assert audio["Microphone"]["prior"] is False
    assert audio["Already muted"]["prior"] is True
    assert audio["Microphone"]["desired"] is False
    assert audio["Microphone"]["ambiguous"] is False
    assert audio["Already muted"]["ambiguous"] is False
    assert "audio_review" not in result and "scene_review" not in result
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "restored"
    assert "audio_review" not in result and "scene_review" not in result
    assert obs.current == "Live"
    assert obs.muted == {"Microphone": False, "Already muted": True}
    assert not terminated
    guard.close()
    assert not events[-1].alive


def test_delayed_expected_events_are_correlated_within_bounded_wait(tmp_path):
    guard, _, obs, events, _, _ = setup_monitored_guard(tmp_path)
    timers = []

    def delayed(callback, *args):
        timer = Timer(0.02, callback, args=args)
        timers.append(timer)
        timer.start()

    def mute(name, value):
        obs.muted[name] = value
        delayed(events[-1].emit, name, value)

    def scene(name):
        obs.current = name
        delayed(events[-1].emit_scene, name)

    obs.set_input_mute = mute
    obs.set_current_program_scene = scene
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    result = guard.tick(now=111, healthy=True)
    for timer in timers:
        timer.join()
    assert result["action"] == "restored"
    assert "audio_review" not in result and "scene_review" not in result
    assert obs.current == "Live" and obs.muted["Microphone"] is False
    guard.close()


def test_manual_unmute_desire_survives_safety_remute(tmp_path):
    guard, state, obs, events, terminated, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.muted["Already muted"] = False
    events[-1].emit("Already muted", False)
    result = guard.tick(now=111, healthy=False)
    item = state.data["brb"]["audio"]["Already muted"]
    assert item["prior"] is True and item["desired"] is False
    assert not item["ambiguous"] and obs.muted["Already muted"]
    assert "audio_review" not in result and not terminated
    recovered = guard.tick(now=112, healthy=True)
    assert recovered["action"] == "restored"
    assert obs.muted["Already muted"] is False
    assert not terminated
    guard.close()


def test_missing_mute_event_keeps_only_affected_input_muted(tmp_path):
    guard, state, obs, events, _, _ = setup_monitored_guard(tmp_path)
    obs.set_input_mute = lambda name, value: obs.muted.__setitem__(name, value)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "restored" and obs.current == "Live"
    assert result["audio_desired"] == {"Microphone": False}
    assert obs.muted["Microphone"] and obs.muted["Already muted"]
    assert state.data["stream_audio_review"]["Microphone"] is False
    guard.close()


def test_missing_scene_event_prevents_scene_restore_but_audio_recovers(tmp_path):
    guard, _, obs, _, _, _ = setup_monitored_guard(tmp_path)
    obs.set_current_program_scene = lambda name: setattr(obs, "current", name)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "scene_review" and obs.current == BRB_SCENE
    assert result["scene_review"] == "Live" and obs.muted["Microphone"] is False
    guard.close()


def test_missing_restore_mute_event_leaves_actual_state_and_reports(tmp_path):
    guard, _, obs, _, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.set_input_mute = lambda name, value: obs.muted.__setitem__(name, value)
    result = guard.tick(now=111, healthy=True)
    assert obs.muted["Microphone"] is False
    assert result["audio_desired"]["Microphone"] is False
    guard.close()


def test_missing_restore_scene_event_reports_uncertain_result(tmp_path):
    guard, _, obs, _, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.set_current_program_scene = lambda name: setattr(obs, "current", name)
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "scene_review" and result["scene_review"] == "Live"
    assert obs.current == "Live"
    guard.close()


def test_multiple_mute_events_are_conservative(tmp_path):
    guard, _, obs, events, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    events[-1].emit("Microphone", False)
    events[-1].emit("Microphone", True)
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "restored"
    assert "Microphone" in result["audio_review"] and obs.muted["Microphone"]
    guard.close()


def test_interrupted_audio_restore_never_replays_after_restart(tmp_path):
    guard, state, obs, _, terminated, factory = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    attempts = []

    def unmute_then_fail(name, muted):
        attempts.append((name, muted))
        obs.muted[name] = muted
        raise RuntimeError("reply lost")

    obs.set_input_mute = unmute_then_fail
    assert guard.tick(now=111, healthy=True)["action"] == "terminate_obs"
    assert state.data["brb"]["phase"] == "restoring" and terminated == [True]
    guard.close()
    restarted = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: None, factory
    )
    result = restarted.tick(now=112, healthy=True)
    assert result["action"] == "restore_interrupted"
    assert attempts == [("Microphone", False)]
    restarted.close()


def test_event_disconnect_reconnect_marks_all_inputs_for_review(tmp_path):
    guard, state, obs, events, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    events[-1].alive = False
    result = guard.tick(now=111, healthy=False)
    assert len(events) == 2 and events[-1].alive
    assert set(result["audio_review"]) == set(obs.muted)
    assert all(item["ambiguous"] for item in state.data["brb"]["audio"].values())
    guard.close()


def test_manual_scene_away_and_back_is_not_overwritten(tmp_path):
    guard, state, obs, events, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    brb = state.data["brb"]
    state.update(
        brb={**brb, "scene_monitor": {**brb["scene_monitor"], "ambiguous": False}}
    )
    obs.current = "Owner"
    events[-1].emit_scene("Owner")
    obs.current = BRB_SCENE
    events[-1].emit_scene(BRB_SCENE)
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "scene_review" and result["scene_review"] == "Live"
    assert obs.current == BRB_SCENE
    assert state.data["stream_scene_review"] == "Live"
    guard.close()


def test_event_gap_prevents_scene_restoration(tmp_path):
    guard, state, obs, events, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    brb = state.data["brb"]
    state.update(
        brb={**brb, "scene_monitor": {**brb["scene_monitor"], "ambiguous": False}}
    )
    events[-1].alive = False
    result = guard.tick(now=111, healthy=True)
    assert result["action"] == "scene_review"
    assert obs.current == BRB_SCENE and state.data["stream_scene_review"] == "Live"
    guard.close()


def test_interleaved_external_and_pending_events_preserve_desire(tmp_path):
    guard, state, obs, events, _, _ = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    obs.muted["Already muted"] = False
    events[-1].emit("Already muted", False)
    # Delay the guardian's own event, then inject an interleaved owner event.
    obs.set_input_mute = lambda name, value: obs.muted.__setitem__(name, value)
    guard.tick(now=111, healthy=False)
    events[-1].emit("Already muted", False)
    events[-1].emit("Already muted", True)
    guard.tick(now=112, healthy=False)
    item = state.data["brb"]["audio"]["Already muted"]
    assert item["desired"] is False and item["ambiguous"]
    guard.close()


def test_restart_event_history_is_never_assumed_complete(tmp_path):
    guard, state, obs, events, _, factory = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    guard.close()
    restarted = StreamGuardian(
        GuardianState(state.path), lambda: obs, lambda: None, factory
    )
    result = restarted.tick(now=111, healthy=True)
    assert result["action"] == "scene_review"
    assert set(result["audio_review"]) == set(obs.muted)
    assert all(obs.muted.values())
    restarted.close()


def test_review_survives_restart_until_explicitly_cleared(tmp_path):
    guard, state, obs, events, _, factory = setup_monitored_guard(tmp_path)
    guard.tick(now=100, healthy=False)
    guard.tick(now=110, healthy=False)
    events[-1].alive = False
    guard.tick(now=111, healthy=True)
    guard.close()
    reloaded = GuardianState(state.path)
    restarted = StreamGuardian(reloaded, lambda: obs, lambda: None, factory)
    result = restarted.tick(now=112, healthy=True)
    assert result["audio_desired"]["Microphone"] is False
    assert result["scene_review"] == "Live"
    reloaded.update(stream_audio_review=None, stream_scene_review=None)
    result = restarted.tick(now=113, healthy=True)
    assert "audio_review" not in result and "scene_review" not in result
    restarted.close()

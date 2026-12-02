import asyncio
import os
import sys

import obsws_python
import pytest
from cynthia.utils.rowan import Rowan

from cynthia_obs.rowan import rowan_emergency
from cynthia_obs.rowan import supervisor as cynthia_rowan
from cynthia_obs.rowan.rowan_emergency import confirm_before_containment, recover
from cynthia_obs.rowan.rowan_state import (
    RowanState,
    StateError,
    acquire_rowan_lock,
)
from cynthia_obs.rowan.supervisor import (
    CLEANUP_SECONDS,
    REBOOT_FORCE_SECONDS,
    Supervisor,
    serve,
)


class Clock:
    now = 100.0

    def __call__(self):
        return self.now


class Services:
    def __init__(self):
        self.calls = []
        self.state = "inactive"

    async def bot_state(self):
        return self.state

    async def obs_exhausted(self):
        return False

    async def start_bot(self):
        self.calls.append("start")

    async def stop_bot(self):
        self.calls.append("stop")

    async def stop_obs(self):
        self.calls.append("stop_obs")

    async def kill_bot(self):
        self.calls.append("kill")

    async def reboot(self, force=False):
        self.calls.append("force" if force else "reboot")


class Stream:
    def tick(self, **kwargs):
        pass

    def confirm_live(self):
        return True


def test_rowan_and_emergency_share_a_persistent_exclusive_lock(tmp_path):
    path = tmp_path / "state.json"
    first = acquire_rowan_lock(path)
    try:
        with pytest.raises(StateError):
            acquire_rowan_lock(path)
    finally:
        os.close(first)
    second = acquire_rowan_lock(path)
    os.close(second)


def test_main_connects_obs_event_monitor(tmp_path, monkeypatch):
    seen = []

    def event_client(**kwargs):
        seen.append(kwargs)
        return object()

    async def serve_stub(supervisor, path, *, lock_fd):
        supervisor.stream.monitor.factory()

    monkeypatch.setattr(obsws_python, "EventClient", event_client)
    monkeypatch.setattr(cynthia_rowan, "serve", serve_stub)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "rowan",
            "--state",
            str(tmp_path / "state.json"),
            "--socket",
            str(tmp_path / "rowan.sock"),
            "--env-file",
            str(tmp_path / "missing.env"),
        ],
    )
    monkeypatch.setenv("OBS_WS_HOST", "127.0.0.1")
    monkeypatch.setenv("OBS_WS_PORT", "4455")
    monkeypatch.setenv("OBS_WS_PASSWORD", "test-password")
    cynthia_rowan.main()
    assert seen == [
        {
            "host": "127.0.0.1",
            "port": 4455,
            "password": "test-password",
            "timeout": 5,
            "subs": 12,
        }
    ]


def test_failed_stop_still_attempts_kill_and_remains_retryable(tmp_path):
    class StopFailure(Services):
        async def stop_bot(self):
            self.calls.append("stop")
            raise RuntimeError("stop failed")

    async def run():
        clock = Clock()
        services = StopFailure()
        rowan = Supervisor(
            RowanState(tmp_path / "state.json"),
            services,
            Stream(),
            "boot-one",
            monotonic=clock,
        )
        rowan.handle({"type": "intent", "action": "shutdown"})
        clock.now += CLEANUP_SECONDS
        with pytest.raises(RuntimeError):
            await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["stop", "kill"]
        assert rowan.lifecycle["phase"] != "hard_stopped"

    asyncio.run(run())


def test_exhausted_obs_service_triggers_rate_limited_recovery(tmp_path, monkeypatch):
    async def run():
        clock = Clock()
        monkeypatch.setattr("cynthia_obs.rowan.rowan_state.time.time", lambda: 10_000)
        services = Services()

        async def exhausted():
            return True

        services.obs_exhausted = exhausted
        state = RowanState(tmp_path / "state.json")
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        state.update(stream_live_intent=True, stream_obs_unavailable_at=9000)
        await rowan._tick_stream(clock.now)
        assert services.calls == ["stop"]
        assert rowan.lifecycle["mode"] == "reboot"
        assert state.data["last_auto_reboot"] == 10_000
        if rowan.stream_task is not None:
            await rowan.stream_task

    asyncio.run(run())


def test_reboot_deadline_survives_bot_status_query_failure(tmp_path):
    class StatusFailure(Services):
        async def bot_state(self):
            raise RuntimeError("systemctl show failed")

    async def run():
        clock = Clock()
        services = StatusFailure()
        rowan = Supervisor(
            RowanState(tmp_path / "state.json"),
            services,
            Stream(),
            "boot-one",
            monotonic=clock,
        )
        rowan.handle({"type": "intent", "action": "reboot"})
        clock.now += CLEANUP_SECONDS
        await rowan.tick()
        assert services.calls == ["reboot"]
        if rowan.stream_task is not None:
            await rowan.stream_task

    asyncio.run(run())


@pytest.mark.parametrize("stuck", [False, True])
def test_shutdown_contains_failed_or_stuck_stream_worker(tmp_path, stuck):
    async def run():
        clock = Clock()
        services = Services()
        state = RowanState(tmp_path / "state.json")
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        rowan.handle({"type": "intent", "action": "shutdown"})
        future = asyncio.get_running_loop().create_future()
        if not stuck:
            future.set_exception(RuntimeError("worker failed"))
        rowan.stream_task = future
        rowan.stream_started = clock.now - 31
        await rowan._tick_stream(clock.now)
        assert services.calls == ["stop_obs"]
        if stuck:
            future.cancel()

    asyncio.run(run())


def test_stale_offline_observation_does_not_skip_stuck_worker_containment(tmp_path):
    async def run():
        clock = Clock()
        services = Services()
        state = RowanState(tmp_path / "state.json")
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        state.update(stream_live_intent=False)
        future = asyncio.get_running_loop().create_future()
        rowan.stream_task = future
        rowan.stream_started = clock.now - 31
        await rowan._tick_stream(clock.now)
        assert services.calls == ["stop_obs"]
        future.cancel()

    asyncio.run(run())


def test_stream_containment_rearms_after_a_successful_observation(tmp_path):
    async def run():
        clock = Clock()
        services = Services()
        rowan = Supervisor(
            RowanState(tmp_path / "state.json"),
            services,
            Stream(),
            "boot-one",
            monotonic=clock,
        )
        rowan.stream_contained = True
        future = asyncio.get_running_loop().create_future()
        future.set_result({"status": "live", "action": "none"})
        rowan.stream_task = future
        await rowan._tick_stream(clock.now)
        assert not rowan.stream_contained
        future = asyncio.get_running_loop().create_future()
        future.set_exception(RuntimeError("worker failed again"))
        rowan.stream_task = future
        await rowan._tick_stream(clock.now)
        assert services.calls == ["stop_obs"]

    asyncio.run(run())


@pytest.mark.parametrize("confirmation", [False, None, "busy"])
def test_reboot_does_not_resume_without_fresh_live_confirmation(tmp_path, confirmation):
    async def run():
        clock = Clock()
        services = Services()
        state = RowanState(tmp_path / "state.json")
        state.update(stream_live_intent=True)
        stream = Stream()
        stream.confirm_live = lambda: confirmation
        rowan = Supervisor(state, services, stream, "boot-one", monotonic=clock)
        rowan.handle({"type": "intent", "action": "reboot"})
        if confirmation == "busy":
            rowan.action_gate.acquire()
        try:
            await rowan._tick_reboot(clock.now, "inactive")
        finally:
            if confirmation == "busy":
                rowan.action_gate.release()
        assert services.calls == ["reboot"]
        assert rowan.lifecycle["resume_live"] is False
        assert rowan.lifecycle["resume_checked"] is True

    asyncio.run(run())


def test_observed_stop_after_reboot_request_revokes_resume(tmp_path):
    class OfflineStream(Stream):
        def tick(self, **kwargs):
            return {"status": "offline", "action": "none"}

    state = RowanState(tmp_path / "state.json")
    state.update(stream_live_intent=True)
    rowan = Supervisor(state, Services(), OfflineStream(), "boot-one")
    rowan.handle({"type": "intent", "action": "reboot"})
    assert rowan.lifecycle["resume_live"] is True
    rowan._perform_stream_tick()
    assert rowan.lifecycle["resume_live"] is False


def test_stream_review_is_reported_to_owner_once(tmp_path):
    async def run():
        clock = Clock()
        state = RowanState(tmp_path / "state.json")
        rowan = Supervisor(state, Services(), Stream(), "boot-one", monotonic=clock)
        report = {
            "action": "scene_review",
            "audio_desired": {"Mic": False},
            "scene_review": "Live",
        }
        for _ in range(2):
            future = asyncio.get_running_loop().create_future()
            future.set_result(report)
            rowan.stream_task = future
            await rowan._tick_stream(clock.now)
        notices = [notice["text"] for notice in state.data["notices"]]
        assert len(notices) == 1
        assert "Mic" in notices[0] and "unmuted" in notices[0] and "Live" in notices[0]
        status = rowan.handle({"type": "status"})
        assert "stream_audio_review" in status and "stream_scene_review" in status

    asyncio.run(run())


def test_rowan_emergency_contains_and_reboots_with_hourly_reservation(
    tmp_path, monkeypatch
):
    async def run():
        clock = Clock()
        monkeypatch.setattr("cynthia_obs.rowan.rowan_state.time.time", lambda: 10_000)
        services = Services()
        services.state = "active"
        state = RowanState(tmp_path / "state.json")
        state.update(stream_live_intent=True)
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)

        async def advance(_):
            clock.now += 1

        await recover(rowan, clock=clock, sleep=advance)
        assert services.calls == [
            "stop_obs",
            "stop",
            "reboot",
            "force",
            "force",
            "force",
        ]
        assert rowan.lifecycle["resume_live"] is True
        assert RowanState(state.path).data["last_auto_reboot"] == 10_000
        restarted = Supervisor(
            RowanState(state.path), Services(), Stream(), "boot-two", monotonic=clock
        )
        await recover(restarted, clock=clock, sleep=advance)
        assert restarted.services.calls == ["stop_obs"]

    asyncio.run(run())


@pytest.mark.parametrize("observed", [True, False, None])
def test_emergency_requires_live_confirmation_before_containment(tmp_path, observed):
    state = RowanState(tmp_path / "state.json")
    state.update(stream_live_intent=True)
    rowan = Supervisor(state, Services(), Stream(), "boot-one")
    rowan.handle({"type": "intent", "action": "reboot"})
    confirm_before_containment(state, lambda: observed)
    assert state.data["stream_live_intent"] is (observed is True)
    assert state.data["lifecycle"]["resume_live"] is (observed is True)


def test_emergency_still_stops_obs_if_state_is_unreadable(tmp_path, monkeypatch):
    state_path = tmp_path / "state.json"
    state_path.write_text("{invalid")
    services = Services()
    monkeypatch.setattr(rowan_emergency, "SystemServices", lambda *_: services)
    monkeypatch.setattr(sys, "argv", ["rowan-emergency", "--state", str(state_path)])
    with pytest.raises(StateError):
        rowan_emergency.main()
    assert services.calls == ["stop_obs"]


def test_rowan_emergency_preserves_intentional_shutdown(tmp_path):
    async def run():
        clock = Clock()
        services = Services()
        services.state = "active"
        rowan = Supervisor(
            RowanState(tmp_path / "state.json"),
            services,
            Stream(),
            "boot-one",
            monotonic=clock,
        )
        rowan.handle({"type": "intent", "action": "shutdown"})

        async def advance(_):
            clock.now += 1

        await recover(rowan, clock=clock, sleep=advance)
        assert services.calls == ["stop_obs", "stop", "kill"]
        assert rowan.lifecycle["mode"] == "shutdown"

    asyncio.run(run())


def test_requested_reboot_survives_supervisor_and_boot_restart(tmp_path):
    async def run():
        clock = Clock()
        state = RowanState(tmp_path / "state.json")
        state.update(stream_live_intent=True)
        services = Services()
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        assert rowan.handle({"type": "intent", "action": "reboot"}) == {"ok": True}
        assert RowanState(state.path).data["lifecycle"]["resume_live"] is True
        services.state = "active"
        await rowan._tick_bot(clock.now, services.state)
        assert services.calls == []
        clock.now += CLEANUP_SECONDS
        await rowan._tick_bot(clock.now, services.state)
        assert services.calls == ["reboot"]
        clock.now += REBOOT_FORCE_SECONDS
        await rowan._tick_bot(clock.now, services.state)
        assert services.calls == ["reboot", "force"]

        restored = RowanState(state.path)
        Supervisor(restored, services, Stream(), "boot-two", monotonic=clock)
        assert restored.data["stream_resume_pending"] is True
        assert restored.data["lifecycle"]["mode"] == "running"

    asyncio.run(run())


def test_intentional_shutdown_survives_reboot_and_never_resumes(tmp_path):
    state = RowanState(tmp_path / "state.json")
    state.update(stream_live_intent=True)
    services = Services()
    rowan = Supervisor(state, services, Stream(), "boot-one")
    rowan.handle({"type": "intent", "action": "shutdown"})
    restored = RowanState(state.path)
    Supervisor(restored, services, Stream(), "boot-two")
    assert restored.data["lifecycle"]["mode"] == "shutdown"
    assert restored.data["stream_resume_pending"] is False
    assert restored.data["stream_live_intent"] is False


def test_automatic_reboot_is_hourly_and_durable(tmp_path, monkeypatch):
    async def run():
        clock = Clock()
        monkeypatch.setattr("cynthia_obs.rowan.rowan_state.time.time", lambda: 10_000)
        state = RowanState(tmp_path / "state.json")
        services = Services()
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        assert await rowan._request_reboot(clock.now, automatic=True)
        assert services.calls == ["stop"]
        restored = RowanState(state.path)
        Supervisor(restored, services, Stream(), "boot-two", monotonic=clock)
        rowan = Supervisor(restored, services, Stream(), "boot-two", monotonic=clock)
        assert not await rowan._request_reboot(clock.now, automatic=True)
        assert services.calls == ["stop"]

    asyncio.run(run())


def test_repeated_starts_are_bounded_and_request_reboot(tmp_path, monkeypatch):
    async def run():
        clock = Clock()
        monkeypatch.setattr("cynthia_obs.rowan.rowan_state.time.time", lambda: 10_000)
        state = RowanState(tmp_path / "state.json")
        services = Services()
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        for _ in range(3):
            await rowan._tick_bot(clock.now, "failed")
            clock.now += 11
        assert services.calls == ["start", "start", "start"]
        await rowan._tick_bot(clock.now, "failed")
        assert services.calls == ["start", "start", "start", "stop"]
        assert rowan.lifecycle["mode"] == "reboot"

    asyncio.run(run())


def test_exhausted_daemon_requests_reboot_but_honors_hourly_limit(
    tmp_path, monkeypatch
):
    async def run():
        clock = Clock()
        monkeypatch.setattr("cynthia_obs.rowan.rowan_state.time.time", lambda: 10_000)
        state = RowanState(tmp_path / "state.json")
        services = Services()
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        rowan.handle(
            {
                "type": "heartbeat",
                "frame_age_seconds": 1,
                "capture_frozen": False,
                "capture_no_signal": False,
                "daemon_failures": [
                    {
                        "daemon": "NXBTDaemon",
                        "incident_id": "incident",
                        "exhausted": True,
                    }
                ],
            }
        )
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["stop"]
        assert rowan.lifecycle["mode"] == "reboot"
        assert state.data["last_auto_reboot"] == 10_000
        restored = RowanState(state.path)
        rowan = Supervisor(restored, services, Stream(), "boot-two", monotonic=clock)
        rowan.handle(
            {
                "type": "heartbeat",
                "frame_age_seconds": 1,
                "capture_frozen": False,
                "capture_no_signal": False,
                "daemon_failures": [
                    {"daemon": "NXBTDaemon", "incident_id": "new", "exhausted": True}
                ],
            }
        )
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["stop"]
        assert rowan.lifecycle["mode"] == "running"

    asyncio.run(run())


def test_non_graceful_request_uses_normal_reboot_without_force_fallback(tmp_path):
    async def run():
        clock = Clock()
        state = RowanState(tmp_path / "state.json")
        services = Services()
        rowan = Supervisor(state, services, Stream(), "boot-one", monotonic=clock)
        rowan.handle({"type": "intent", "action": "reboot", "force": True})
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["reboot"]
        clock.now += REBOOT_FORCE_SECONDS
        restored = RowanState(state.path)
        rowan = Supervisor(restored, services, Stream(), "boot-one", monotonic=clock)
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["reboot"]
        restored = RowanState(state.path)
        rowan = Supervisor(restored, services, Stream(), "boot-two", monotonic=clock)
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["reboot"]

    asyncio.run(run())


def test_restart_deadline_kills_only_the_supervised_bot(tmp_path):
    async def run():
        clock = Clock()
        services = Services()
        rowan = Supervisor(
            RowanState(tmp_path / "state.json"),
            services,
            Stream(),
            "boot-one",
            monotonic=clock,
        )
        rowan.handle({"type": "intent", "action": "restart"})
        clock.now += CLEANUP_SECONDS
        await rowan._tick_bot(clock.now, "active")
        assert services.calls == ["stop", "kill"]
        await rowan._tick_bot(clock.now + 1, "inactive")
        assert rowan.lifecycle["mode"] == "running"

    asyncio.run(run())


def test_health_requires_recent_event_loop_and_capture_progress(tmp_path):
    clock = Clock()
    rowan = Supervisor(
        RowanState(tmp_path / "state.json"),
        Services(),
        Stream(),
        "boot-one",
        monotonic=clock,
    )
    assert not rowan.healthy(clock.now)
    rowan.handle(
        {
            "type": "heartbeat",
            "frame_age_seconds": 1,
            "capture_frozen": False,
            "capture_no_signal": False,
            "daemon_failures": [],
        }
    )
    assert rowan.healthy(clock.now)
    clock.now += 5
    assert not rowan.healthy(clock.now)


def test_unknown_capture_health_is_accepted_but_not_healthy(tmp_path):
    clock = Clock()
    rowan = Supervisor(
        RowanState(tmp_path / "state.json"),
        Services(),
        Stream(),
        "boot-one",
        monotonic=clock,
    )
    result = rowan.handle(
        {
            "type": "heartbeat",
            "frame_age_seconds": 1,
            "capture_frozen": None,
            "capture_no_signal": None,
        }
    )
    assert result["ok"]
    assert not rowan.healthy(clock.now)


def test_missing_capture_health_is_unhealthy(tmp_path):
    clock = Clock()
    rowan = Supervisor(
        RowanState(tmp_path / "state.json"),
        Services(),
        Stream(),
        "boot",
        monotonic=clock,
    )
    rowan.handle({"type": "heartbeat"})
    assert not rowan.healthy(clock.now)


def test_shutdown_is_not_acknowledged_during_an_obs_operation(tmp_path):
    state = RowanState(tmp_path / "state.json")
    rowan = Supervisor(state, Services(), Stream(), "boot-one")
    state.update(stream_live_intent=True, stream_resume_pending=True)
    with rowan.action_gate:
        assert rowan.handle({"type": "intent", "action": "shutdown"}) == {
            "ok": False,
            "error": "busy",
        }
        assert state.data["stream_live_intent"] is True
        assert state.data["stream_resume_pending"] is True
    assert rowan.handle({"type": "intent", "action": "shutdown"}) == {"ok": True}
    assert state.data["stream_live_intent"] is False
    assert state.data["stream_resume_pending"] is False


def test_queued_stream_tick_rechecks_shutdown_after_intent(tmp_path):
    class Capture:
        def __init__(self):
            self.arguments = None

        def tick(self, **kwargs):
            self.arguments = kwargs

    state = RowanState(tmp_path / "state.json")
    stream = Capture()
    clock = Clock()
    rowan = Supervisor(state, Services(), stream, "boot-one", monotonic=clock)
    state.update(stream_live_intent=True, stream_resume_pending=True)
    assert rowan.handle({"type": "intent", "action": "shutdown"}) == {"ok": True}
    clock.now += 11
    rowan._perform_stream_tick()
    assert stream.arguments["shutdown"] is True
    assert stream.arguments["resume"] is False


def test_socket_acknowledges_only_after_persisting_intent_and_notices(tmp_path):
    async def run():
        state = RowanState(tmp_path / "state.json")
        state.update(stream_live_intent=True)
        state.queue_notice("Recovery occurred.")
        rowan = Supervisor(state, Services(), Stream(), "boot-one")
        path = tmp_path / "rowan.sock"
        task = asyncio.create_task(serve(rowan, path))
        try:
            async with asyncio.timeout(2):
                while not path.exists():
                    await asyncio.sleep(0.01)
            client = Rowan(str(path))
            result = await client.request(
                {
                    "type": "heartbeat",
                    "frame_age_seconds": None,
                    "capture_frozen": None,
                    "capture_no_signal": None,
                }
            )
            notice = result["notices"][0]
            assert notice["text"] == "Recovery occurred."
            await client.request({"type": "ack_notice", "id": notice["id"]})
            assert RowanState(state.path).data["notices"] == []
            await client.intent("reboot")
            persisted = RowanState(state.path).data["lifecycle"]
            assert persisted["mode"] == "reboot"
            assert persisted["resume_live"] is True
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    asyncio.run(run())

"""Independent lifecycle and stream supervisor for a systemd deployment."""

import argparse
import asyncio
import json
import logging
import math
import os
import socket
import struct
import threading
import time
from pathlib import Path

from dotenv import dotenv_values

from cynthia_obs.guardian.guardian_state import (
    REBOOT_COOLDOWN,
    GuardianState,
    StateError,
    acquire_guardian_lock,
)

logger = logging.getLogger("cynthia.guardian")

CLEANUP_SECONDS = 300
REBOOT_FORCE_SECONDS = 30
HEARTBEAT_SECONDS = 10
STARTUP_SECONDS = 120
RETRY_SECONDS = 10
MAX_STARTS = 3
START_WINDOW = 1800
HEALTH_RESET_SECONDS = 300
STREAM_WORKER_SECONDS = 30
MAX_MESSAGE = 65536


class SystemServices:
    """Control only the dedicated Cynthia systemd units."""

    def __init__(self, bot_unit, obs_unit):
        self.bot_unit = bot_unit
        self.obs_unit = obs_unit

    async def command(self, *args):
        """Run one bounded systemctl command and return its output."""
        process = await asyncio.create_subprocess_exec(
            "systemctl",
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), 10)
        except TimeoutError:
            process.kill()
            await process.wait()
            raise RuntimeError("systemctl timed out")
        if process.returncode:
            raise RuntimeError(
                f"systemctl {' '.join(args)} failed: "
                f"{stderr.decode(errors='replace').strip()}"
            )
        return stdout.decode(errors="replace").strip()

    async def bot_state(self):
        """Read the supervised bot unit's validated systemd state."""
        result = await self.command(
            "show", "-p", "ActiveState", "--value", self.bot_unit
        )
        if result not in {"active", "activating", "deactivating", "inactive", "failed"}:
            raise RuntimeError(f"Unknown bot unit state: {result!r}")
        return result

    async def obs_exhausted(self):
        """Detect OBS exhausting its configured systemd restart limit."""
        output = await self.command(
            "show",
            "-p",
            "LoadState",
            "-p",
            "ActiveState",
            "-p",
            "Result",
            self.obs_unit,
        )
        fields = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
        return (
            fields.get("LoadState") == "loaded"
            and fields.get("ActiveState") == "failed"
            and fields.get("Result") == "start-limit-hit"
        )

    async def start_bot(self):
        """Request a nonblocking start of the dedicated bot unit."""
        await self.command("--no-block", "start", self.bot_unit)

    async def stop_bot(self):
        """Request a graceful, nonblocking stop of the dedicated bot unit."""
        await self.command("--no-block", "stop", self.bot_unit)

    async def stop_obs(self):
        """Request a nonblocking stop of the dedicated OBS unit."""
        await self.command("--no-block", "stop", self.obs_unit)

    async def kill_bot(self):
        """Kill processes in the dedicated bot unit after the cleanup deadline."""
        await self.command("kill", "--kill-whom=all", "--signal=SIGKILL", self.bot_unit)

    async def reboot(self, force=False):
        """Request a normal reboot or a direct forced reboot."""
        if force:
            await self.command("--force", "--force", "reboot")
        else:
            await self.command("--no-block", "reboot")


def terminate_obs(unit):
    """Stop the dedicated OBS service without matching arbitrary processes."""
    import subprocess

    result = subprocess.run(
        ["systemctl", "--no-block", "stop", unit],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(f"Could not stop the dedicated OBS unit: {result.stderr}")


class Supervisor:
    """Persist lifecycle intent before supervising the bot and stream."""

    def __init__(self, state, services, stream, boot_id, *, monotonic=time.monotonic):
        self.state = state
        self.services = services
        self.stream = stream
        self.boot_id = boot_id
        self.monotonic = monotonic
        self.last_heartbeat = None
        self.frame_age = None
        self.capture_frozen = True
        self.capture_no_signal = True
        self.failures = []
        self.progress_since = None
        self.started_waiting = monotonic()
        self.next_start = monotonic()
        self.stream_task = None
        self.stream_started = None
        self.next_stream = monotonic()
        self.stream_stuck = False
        self.stream_contained = False
        self.last_stream_action = None
        self.last_stream_review = None
        self.obs_exhaustion_reported = False
        self.action_gate = threading.Lock()
        self._initialize()

    def _initialize(self):
        lifecycle = dict(self.state.data.get("lifecycle") or {})
        previous_boot = lifecycle.get("boot_id")
        if previous_boot and previous_boot != self.boot_id:
            resume = (
                lifecycle.get("mode") == "reboot"
                and lifecycle.get("resume_live") is True
            )
            mode = "shutdown" if lifecycle.get("mode") == "shutdown" else "running"
            lifecycle = {"boot_id": self.boot_id, "mode": mode, "starts": []}
            if mode == "shutdown":
                lifecycle["requested_at"] = self.monotonic() - CLEANUP_SECONDS
                lifecycle["phase"] = "requested"
            self.state.update(lifecycle=lifecycle, stream_resume_pending=resume)
            if resume:
                self.state.queue_notice(
                    "The host rebooted during a broadcast; the guardian will "
                    "attempt recovery on the BRB scene."
                )
            elif mode != "shutdown":
                self.state.queue_notice("The host rebooted; Cynthia is recovering.")
        elif not previous_boot:
            lifecycle = {"boot_id": self.boot_id, "mode": "running", "starts": []}
            self.state.update(lifecycle=lifecycle, stream_resume_pending=False)

    @property
    def lifecycle(self):
        """Return a snapshot of the persisted lifecycle intent."""
        return dict(self.state.data.get("lifecycle") or {})

    def _save_lifecycle(self, **changes):
        self.state.update(lifecycle={**self.lifecycle, **changes})

    def handle(self, request):
        """Validate one privileged bot message and persist accepted intent."""
        if not isinstance(request, dict):
            raise ValueError("Request must be an object.")
        kind = request.get("type")
        if kind == "heartbeat":
            age = request.get("frame_age_seconds")
            frozen = request.get("capture_frozen")
            no_signal = request.get("capture_no_signal", True)
            failures = request.get("daemon_failures", [])
            if (
                (
                    age is not None
                    and (
                        isinstance(age, bool)
                        or not isinstance(age, (int, float))
                        or not math.isfinite(age)
                        or age < 0
                    )
                )
                or (frozen is not None and type(frozen) is not bool)
                or (no_signal is not None and type(no_signal) is not bool)
                or not isinstance(failures, list)
            ):
                raise ValueError("Invalid heartbeat.")
            now = self.monotonic()
            if (
                self.last_heartbeat is None
                or now - self.last_heartbeat > HEARTBEAT_SECONDS
            ):
                self.progress_since = now
            self.last_heartbeat = now
            self.frame_age = age
            self.capture_frozen = frozen is not False
            self.capture_no_signal = no_signal is not False
            self.failures = [
                failure
                for failure in failures
                if isinstance(failure, dict)
                and failure.get("exhausted") is True
                and isinstance(failure.get("incident_id"), str)
                and isinstance(failure.get("daemon"), str)
            ]
            return {"ok": True, "notices": list(self.state.data.get("notices") or [])}
        if kind == "ack_notice":
            notice_id = request.get("id")
            if not isinstance(notice_id, str) or len(notice_id) > 64:
                raise ValueError("Invalid notice ID.")
            self.state.acknowledge_notice(notice_id)
            return {"ok": True}
        if kind == "status":
            return {
                "ok": True,
                "lifecycle": self.lifecycle.get("mode"),
                "capture_healthy": self.healthy(self.monotonic()),
                "stream_live_intent": self.state.data.get("stream_live_intent"),
                "stream_resume_pending": self.state.data.get("stream_resume_pending"),
                "last_auto_reboot": self.state.data.get("last_auto_reboot"),
                "daemon_failures": self.failures,
                "stream_audio_review": self.state.data.get("stream_audio_review"),
                "stream_scene_review": self.state.data.get("stream_scene_review"),
            }
        if kind == "start":
            if not self.action_gate.acquire(blocking=False):
                return {"ok": False, "error": "busy"}
            try:
                mode = self.lifecycle.get("mode")
                if mode == "reboot":
                    raise ValueError("A host reboot is already in progress.")
                if mode != "restart":
                    self._save_lifecycle(mode="running", starts=[])
                    self.state.update(stream_resume_pending=False)
                    self.next_start = self.monotonic()
            finally:
                self.action_gate.release()
            return {"ok": True}
        if kind == "intent":
            action = request.get("action")
            force = request.get("force", False)
            if action not in {"restart", "reboot", "shutdown"} or not isinstance(
                force, bool
            ):
                raise ValueError("Invalid lifecycle intent.")
            if not self.action_gate.acquire(blocking=False):
                return {"ok": False, "error": "busy"}
            try:
                current = self.lifecycle
                if current.get("mode") != action:
                    lifecycle = {
                        **current,
                        "mode": action,
                        "requested_at": self.monotonic(),
                        "force": force,
                        "starts": (
                            [] if action == "restart" else current.get("starts", [])
                        ),
                        "resume_live": (
                            action == "reboot"
                            and self.state.data.get("stream_live_intent") is True
                        ),
                        "resume_checked": False,
                        "phase": "requested",
                    }
                    changes = {"lifecycle": lifecycle}
                    if action == "shutdown":
                        changes.update(
                            stream_live_intent=False, stream_resume_pending=False
                        )
                    self.state.update(**changes)
            finally:
                self.action_gate.release()
            return {"ok": True}
        raise ValueError("Unknown request.")

    def healthy(self, now):
        """Require a fresh heartbeat and fresh, nonfrozen capture with signal."""
        return (
            self.last_heartbeat is not None
            and now - self.last_heartbeat <= HEARTBEAT_SECONDS
            and self.frame_age is not None
            and self.frame_age + now - self.last_heartbeat <= 5
            and not self.capture_frozen
            and not self.capture_no_signal
        )

    async def _request_reboot(self, now, *, automatic):
        if not self.action_gate.acquire(blocking=False):
            return False
        try:
            lifecycle = {
                **self.lifecycle,
                "mode": "reboot",
                "requested_at": now,
                "force": False,
                "phase": "requested",
                "resume_live": self.state.data.get("stream_live_intent") is True,
                "resume_checked": False,
            }
            if automatic:
                if not self.state.reserve_automatic_reboot(lifecycle=lifecycle):
                    return False
                self.state.queue_notice(
                    "Automatic recovery requested a host reboot after repeated failures."
                )
            else:
                self.state.update(lifecycle=lifecycle)
        finally:
            self.action_gate.release()
        await self.services.stop_bot()
        return True

    async def _confirm_resume(self):
        if (
            self.lifecycle.get("resume_live") is not True
            or self.lifecycle.get("resume_checked") is True
            or self.stream is None
        ):
            return
        # A crash during the probe must not preserve stale permission to resume.
        self._save_lifecycle(resume_live=False, resume_checked=True)
        if not self.action_gate.acquire(blocking=False):
            self.state.queue_notice(
                "OBS live output could not be confirmed before reboot; "
                "automatic stream resume was disabled."
            )
            return
        try:
            confirmed = await asyncio.wait_for(
                asyncio.to_thread(self.stream.confirm_live), timeout=6
            )
            if confirmed is True:
                self._save_lifecycle(resume_live=True)
        except Exception:
            logger.warning(
                "Could not confirm live output before reboot.", exc_info=True
            )
        finally:
            self.action_gate.release()
        if self.lifecycle.get("resume_live") is not True:
            self.state.queue_notice(
                "OBS live output could not be confirmed before reboot; "
                "automatic stream resume was disabled."
            )

    async def _tick_reboot(self, now, bot_state):
        lifecycle = self.lifecycle
        phase = lifecycle.get("phase", "requested")
        since = lifecycle.get("requested_at", now)
        if phase == "requested":
            if lifecycle.get("force"):
                await self._confirm_resume()
                self._save_lifecycle(phase="normal_sent", normal_at=now)
                await self.services.reboot()
            elif bot_state in {"inactive", "failed"} or now - since >= CLEANUP_SECONDS:
                await self._confirm_resume()
                self._save_lifecycle(phase="normal_sent", normal_at=now)
                await self.services.reboot()
        elif (
            phase == "normal_sent"
            and not lifecycle.get("force")
            and now - lifecycle.get("normal_at", now) >= REBOOT_FORCE_SECONDS
        ):
            self._save_lifecycle(phase="force_sent", force_at=now, force_attempts=1)
            self.state.queue_notice(
                "The normal host reboot did not complete; forced reboot was requested."
            )
            await self.services.reboot(force=True)
        elif (
            phase == "force_sent"
            and lifecycle.get("force_attempts", 1) < 3
            and now - lifecycle.get("force_at", now) >= REBOOT_FORCE_SECONDS
        ):
            self._save_lifecycle(
                force_at=now, force_attempts=lifecycle.get("force_attempts", 1) + 1
            )
            await self.services.reboot(force=True)

    async def _tick_bot(self, now, bot_state):
        lifecycle = self.lifecycle
        mode = lifecycle.get("mode", "running")
        if mode == "reboot":
            await self._tick_reboot(now, bot_state)
            return
        if mode == "shutdown":
            if (
                bot_state in {"active", "activating", "deactivating"}
                and lifecycle.get("phase") != "hard_stopped"
                and now - lifecycle.get("requested_at", now) >= CLEANUP_SECONDS
            ):
                try:
                    await self.services.stop_bot()
                finally:
                    await self.services.kill_bot()
                self._save_lifecycle(phase="hard_stopped")
            return
        if mode == "restart":
            if bot_state in {"inactive", "failed"}:
                self._save_lifecycle(mode="running")
                self.started_waiting = now
                self.last_heartbeat = None
                self.progress_since = None
            elif (
                lifecycle.get("phase") != "hard_stopped"
                and now - lifecycle.get("requested_at", now) >= CLEANUP_SECONDS
            ):
                try:
                    await self.services.stop_bot()
                finally:
                    await self.services.kill_bot()
                self._save_lifecycle(phase="hard_stopped")
                self.state.queue_notice(
                    "Cynthia did not finish shutting down in time; "
                    "the guardian terminated its supervised process."
                )
            return

        if (
            self.failures
            and self.last_heartbeat is not None
            and now - self.last_heartbeat <= HEARTBEAT_SECONDS
        ):
            requested = await self._request_reboot(now, automatic=True)
            if self.lifecycle.get("mode") == "reboot":
                return
            last_reboot = self.state.data.get("last_auto_reboot", 0)
            if (
                not requested
                and last_reboot
                and time.time() - last_reboot < REBOOT_COOLDOWN
            ):
                reported = list(self.state.data.get("reported_incidents") or [])
                changed = False
                for failure in self.failures:
                    incident = failure["incident_id"]
                    if incident not in reported:
                        self.state.queue_notice(
                            f"Daemon {failure['daemon'][:80]} exhausted local recovery. "
                            "Automatic reboot is in cooldown; the daemon remains contained."
                        )
                        reported.append(incident)
                        changed = True
                if changed:
                    self.state.update(reported_incidents=reported[-100:])

        if bot_state in {"active", "activating"}:
            if (
                self.progress_since is not None
                and self.last_heartbeat is not None
                and now - self.last_heartbeat <= HEARTBEAT_SECONDS
                and now - self.progress_since >= HEALTH_RESET_SECONDS
                and lifecycle.get("starts")
            ):
                self._save_lifecycle(starts=[])
            last_progress = (
                self.last_heartbeat
                if self.last_heartbeat is not None
                else self.started_waiting
            )
            limit = (
                HEARTBEAT_SECONDS
                if self.last_heartbeat is not None
                else STARTUP_SECONDS
            )
            if now - last_progress > limit:
                self._save_lifecycle(
                    mode="restart", requested_at=now, phase="requested"
                )
                await self.services.stop_bot()
            return
        if bot_state == "deactivating" or now < self.next_start:
            return
        starts = [t for t in lifecycle.get("starts", []) if now - t < START_WINDOW]
        if len(starts) >= MAX_STARTS:
            await self._request_reboot(now, automatic=True)
            return
        starts.append(now)
        self._save_lifecycle(starts=starts)
        self.started_waiting = now
        self.last_heartbeat = None
        self.progress_since = None
        self.next_start = now + RETRY_SECONDS
        await self.services.start_bot()

    async def _tick_stream(self, now):
        if (
            self.lifecycle.get("mode") == "running"
            and (
                self.state.data.get("stream_live_intent") is True
                or self.state.data.get("stream_resume_pending") is True
            )
            and (
                self.state.data.get("stream_obs_unavailable_at") is not None
                or self.state.data.get("stream_resume_obs_unavailable_at") is not None
            )
        ):
            try:
                exhausted = await self.services.obs_exhausted()
            except Exception:
                logger.warning("Could not check the OBS service state.", exc_info=True)
            else:
                if exhausted:
                    requested = await self._request_reboot(now, automatic=True)
                    if not self.obs_exhaustion_reported:
                        last_reboot = self.state.data.get("last_auto_reboot", 0)
                        if requested:
                            self.state.queue_notice(
                                "The supervised OBS service exhausted its restart "
                                "limit; automatic host recovery was requested."
                            )
                            self.obs_exhaustion_reported = True
                        elif (
                            last_reboot and time.time() - last_reboot < REBOOT_COOLDOWN
                        ):
                            self.state.queue_notice(
                                "The supervised OBS service exhausted its restart "
                                "limit; automatic reboot is in cooldown."
                            )
                            self.obs_exhaustion_reported = True
        if self.stream_task is not None:
            if not self.stream_task.done():
                if now - self.stream_started > STREAM_WORKER_SECONDS:
                    self.stream_stuck = True
                    if not self.stream_contained:
                        await self.services.stop_obs()
                        self.stream_contained = True
                        self.state.update(stream_resume_pending=False)
                        self.state.queue_notice(
                            "The stream guardian became unresponsive; its "
                            "supervised OBS service was asked to stop for safety."
                        )
                return
            try:
                report = self.stream_task.result()
            except Exception:
                logger.exception("Stream guardian failed.")
                if not self.stream_contained:
                    await self.services.stop_obs()
                    self.stream_contained = True
                    self.state.update(stream_resume_pending=False)
                    self.state.queue_notice(
                        "The stream guardian failed; its supervised OBS service "
                        "was asked to stop as a safety precaution."
                    )
            else:
                action = report.get("action") if isinstance(report, dict) else None
                if (
                    not self.stream_stuck
                    and isinstance(report, dict)
                    and report.get("status") in {"live", "offline", "brb"}
                ):
                    self.stream_contained = False
                notices = {
                    "entered": "The stream guardian switched to BRB after capture health failed.",
                    "restored": "Capture recovered; the guardian restored the previous OBS scene.",
                    "released": "Capture recovered; the guardian left your manually selected scene unchanged.",
                    "stopped": "The guardian stopped the broadcast after five minutes on BRB.",
                    "resumed": "The guardian resumed the broadcast on BRB after the host rebooted.",
                    "resume_refused": "The guardian could not safely resume the broadcast.",
                    "terminate_obs": "OBS could not be controlled safely; the guardian requested its service stop.",
                    "termination_failed": "The guardian could not stop the OBS service; stream safety is not confirmed.",
                }
                if action in notices and action != self.last_stream_action:
                    self.state.queue_notice(notices[action])
                self.last_stream_action = action
                if isinstance(report, dict):
                    audio = report.get("audio_desired")
                    scene = report.get("scene_review")
                    review = (audio, scene)
                    if (audio or scene) and review != self.last_stream_review:
                        pieces = []
                        if scene:
                            pieces.append(f"scene {str(scene)[:100]!r}")
                        if isinstance(audio, dict):
                            labels = [
                                f"{str(name)[:80]!r}: {'muted' if muted else 'unmuted'}"
                                for name, muted in list(audio.items())[:10]
                            ]
                            pieces.append("audio " + ", ".join(labels))
                            if len(audio) > 10:
                                pieces.append(
                                    "additional inputs are in guardian status"
                                )
                        self.state.queue_notice(
                            "OBS recovery needs manual review; last desired states: "
                            + "; ".join(pieces)
                        )
                    self.last_stream_review = review if audio or scene else None
            self.stream_task = None
            self.next_stream = now + 1
            return
        if now < self.next_stream:
            return
        self.stream_started = now
        self.stream_task = asyncio.create_task(
            asyncio.to_thread(self._perform_stream_tick)
        )

    def _perform_stream_tick(self):
        with self.action_gate:
            now = self.monotonic()
            lifecycle = self.lifecycle
            mode = lifecycle.get("mode")
            result = self.stream.tick(
                now=time.time(),
                healthy=self.healthy(now),
                shutdown=mode == "shutdown"
                and now - lifecycle.get("requested_at", now) >= 10,
                resume=mode == "running"
                and self.state.data.get("stream_resume_pending") is True,
            )
            if (
                mode == "reboot"
                and isinstance(result, dict)
                and result.get("status") == "offline"
                and self.lifecycle.get("resume_live") is True
            ):
                self._save_lifecycle(resume_live=False)
            return result

    async def tick(self):
        """Advance stream and bot supervision without blocking on the OBS worker."""
        now = self.monotonic()
        await self._tick_stream(now)
        try:
            bot_state = await self.services.bot_state()
        except Exception:
            mode = self.lifecycle.get("mode")
            if mode not in {"reboot", "restart", "shutdown"}:
                raise
            logger.warning("Could not check the bot service state.", exc_info=True)
            bot_state = "unknown" if mode == "reboot" else "active"
        await self._tick_bot(now, bot_state)


def notify_systemd(message):
    """Send a notification only when running under a systemd notify socket."""
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
        sock.connect(address)
        sock.sendall(message.encode())


async def serve(supervisor, path, *, lock_fd=None):
    """Serve privileged local requests and publish the systemd watchdog heartbeat."""
    path = Path(path)
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    owns_lock = lock_fd is None
    if owns_lock:
        lock_fd = acquire_guardian_lock(supervisor.state.path)
    if path.is_symlink() or (path.exists() and not path.is_socket()):
        if owns_lock:
            os.close(lock_fd)
        raise RuntimeError("Guardian socket path is not a socket.")
    if path.exists():
        path.unlink()

    async def connection(reader, writer):
        try:
            peer = writer.get_extra_info("socket")
            _, uid, _ = struct.unpack(
                "3i", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            )
            if uid not in {0, os.geteuid()}:
                raise PermissionError("Guardian request is not authorized.")
            data = await asyncio.wait_for(reader.readline(), 2)
            if len(data) > MAX_MESSAGE or not data.endswith(b"\n"):
                raise ValueError("Invalid message size.")
            result = supervisor.handle(json.loads(data))
        except Exception as error:
            logger.warning("Rejected guardian request: %s", error)
            result = {"ok": False}
        try:
            writer.write(json.dumps(result).encode() + b"\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    try:
        server = await asyncio.start_unix_server(
            connection, path=str(path), limit=MAX_MESSAGE + 1
        )
        os.chmod(path, 0o600)
        async with server:
            notify_systemd("READY=1")
            while True:
                try:
                    await supervisor.tick()
                except Exception:
                    logger.exception("Guardian supervision failed.")
                if not supervisor.stream_stuck:
                    notify_systemd("WATCHDOG=1")
                await asyncio.sleep(1)
    finally:
        if owns_lock:
            os.close(lock_fd)


def main():
    """Load local configuration and run the independent supervisor."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", default="/run/cynthia-guardian/guardian.sock")
    parser.add_argument("--state", default="/var/lib/cynthia-guardian/state.json")
    parser.add_argument("--bot-unit", default="cynthia-bot.service")
    parser.add_argument("--obs-unit", default="cynthia-obs.service")
    parser.add_argument("--env-file", default=".env")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    from obsws_python import EventClient, ReqClient

    from cynthia_obs.guardian.guardian_stream import StreamGuardian

    values = {**dotenv_values(args.env_file), **os.environ}
    host = values.get("OBS_WS_HOST") or "127.0.0.1"
    if host not in {"localhost", "127.0.0.1", "::1"}:
        raise RuntimeError("Guardian requires a loopback OBS WebSocket host.")
    port = int(values.get("OBS_WS_PORT") or 4455)
    password = values.get("OBS_WS_PASSWORD") or ""

    def obs_factory():
        return ReqClient(host=host, port=port, password=password, timeout=5)

    def event_factory():
        return EventClient(host=host, port=port, password=password, timeout=5, subs=12)

    lock_fd = acquire_guardian_lock(args.state)
    try:
        try:
            state = GuardianState(args.state)
        except StateError:
            logger.critical(
                "Guardian state is unreadable; stopping the dedicated OBS service."
            )
            terminate_obs(args.obs_unit)
            raise
        stream = StreamGuardian(
            state,
            obs_factory,
            lambda: terminate_obs(args.obs_unit),
            event_factory=event_factory,
        )
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        supervisor = Supervisor(
            state, SystemServices(args.bot_unit, args.obs_unit), stream, boot_id
        )
        try:
            asyncio.run(serve(supervisor, args.socket, lock_fd=lock_fd))
        finally:
            stream.close()
    finally:
        os.close(lock_fd)


if __name__ == "__main__":
    main()

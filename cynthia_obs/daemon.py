"""Own OBS WebSocket control and overlay synchronization in a service process."""

import asyncio
import logging
import socket
import subprocess
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from cycapture.streamcfg import (
    parse_fps,
    parse_height,
    setting,
    shows_no_signal,
)
from cynthia.daemons.service import ServiceDaemon
from cynthia.utils.ipc import IPCError

from .control import OBSControl, OBSError
from .layout import LayoutError, load_layout
from .overlaysync import CHECK_SECONDS, SAMPLE_SECONDS, OverlaySync

logger = logging.getLogger(__name__)

POLL_SECONDS = 2.0
OBS_STARTUP_GRACE_SECONDS = 10
DEFAULT_RESTART_HOURS = 24
STOP_TIMEOUT_SECONDS = 60
DEFAULT_NO_SIGNAL_STOP_MINUTES = 10
OUTPUT_WORKER_TIMEOUT_SECONDS = 30
SHUTDOWN_TIMEOUT_SECONDS = 5
OBS_UNIT = "cynthia-obs.service"


class OBSProcessPolicy:
    PROCESS_TARGET = "obs"
    PROCESS_REQUIRES = ("capture",)
    PROCESS_DM_ONLY = True
    PROCESS_STOP_IF_INACTIVE = True

    def __init__(self, manager, name):
        self.manager = manager
        self.name = name

    def initialize(self):
        state = getattr(self.manager, "process_state", None)
        self.manager.uns.obs_process_suspended = bool(
            state is not None and self.PROCESS_TARGET in state.stopped
        )

    async def process_status(self):
        result = await self.manager.request(self.name, "process_state", timeout=20)
        return {"running": not result["closed"]}

    async def process_can_stop(self):
        await self.manager.request(self.name, "check_process_stop", timeout=40)

    async def process_stream_guard(self):
        try:
            status = await self.manager.request(self.name, "status", timeout=10)
            streaming, recording = status.get("streaming"), status.get("recording")
            if streaming is True or recording is True:
                return True
            if streaming is False and recording is False:
                return False
        except Exception:
            pass
        try:
            state = await self.manager.request(self.name, "process_state", timeout=20)
            if state == {"closed": True}:
                return False
        except Exception:
            pass
        return None

    @asynccontextmanager
    async def process_output_hold(self):
        token = uuid.uuid4().hex
        try:
            result = await self.manager.request(
                self.name, "hold_output_starts", token=token, timeout=40
            )
            if result != {"held": True}:
                raise OBSError("Cannot coordinate OBS output starts.")
            yield
        finally:
            await asyncio.shield(
                self.manager.request(
                    self.name, "release_output_starts", token=token, timeout=40
                )
            )

    async def process_stop(self):
        self.manager.uns.obs_process_suspended = True
        return await self.manager.request(
            self.name, "set_process", running=False, timeout=60
        )

    async def process_start(self):
        return await self.manager.request(
            self.name, "set_process", running=True, timeout=60
        )

    async def process_started(self):
        self.manager.uns.obs_process_suspended = False


class OBSDaemon(ServiceDaemon):
    """Control OBS and synchronize its live overlays outside the Discord bot."""

    CONFIG_SECTION = "obs"
    AUTO_RESTART = True
    MONITOR_HEARTBEAT = True
    MANAGER_POLICY = OBSProcessPolicy
    REQUIRES = ()
    OPTIONAL_PEERS = ("OBSFeedDaemon", "LibrarianDaemon")

    async def initialize(self):
        """Create the child-owned OBS client, output gate, and overlay worker."""
        config = self.context.config
        self.obs = OBSControl.from_context(self.context.env, config)
        self._output_lock = asyncio.Lock()
        self._output_worker = None
        self._output_stalled = False
        self._process_change_token = None
        self.overlay = OverlaySync(config)
        self.was_connected = False
        self._prepare_after = None
        self.last_status = None
        self.restart_task = None
        self.no_signal_since = None
        self._auto_sync = bool(config.get("obs_auto_sync", True))
        await asyncio.to_thread(self._initialize_shared_state)

    def _initialize_shared_state(self):
        try:
            self.context.uns.obs_active = False
            self.context.uns.obs_overlay_sync = None
        except (EOFError, OSError):
            pass

    @property
    def operations(self):
        """Expose the supported OBS control operations through bounded IPC."""
        operations = {
            "status": self.status,
            "start_stream": self.start_stream,
            "stop_stream": self.stop_stream,
            "end_stream": self.end_stream,
            "start_record": self.start_record,
            "stop_record": self.stop_record,
            "set_video": self.set_video,
            "set_stream_key": self.set_stream_key,
            "screenshot": self.screenshot,
            "source_screenshot": self.source_screenshot,
            "play_audio": self.play_audio,
            "apply_layout": self.apply_layout,
            "prepare": self.prepare,
            "process_state": self.process_state,
            "check_process_stop": self.check_process_stop,
            "set_process": self.set_process,
            "hold_output_starts": self.hold_output_starts,
            "release_output_starts": self.release_output_starts,
        }
        return {
            name: self._report_errors(handler) for name, handler in operations.items()
        }

    @staticmethod
    def _report_errors(handler):
        async def report(**arguments):
            try:
                return await handler(**arguments)
            except (OBSError, LayoutError, OSError) as error:
                raise IPCError(str(error)) from error

        return report

    async def status(self):
        return await asyncio.to_thread(self.obs.status)

    async def start_stream(self):
        await self._output(self._start_output, self.obs.start_stream)

    async def stop_stream(self):
        await self._output(self.obs.stop_stream)

    async def end_stream(self):
        """Stop streaming only if OBS reports that output is active."""
        return await self._output(self._end_stream)

    def _end_stream(self):
        try:
            status = self.obs.status()
        except OBSError:
            try:
                if self._process_state() == {"closed": True}:
                    return False
            except OBSError:
                pass
            raise
        if not status["streaming"]:
            return False
        self.obs.stop_stream()
        return True

    async def start_record(self):
        await self._output(self._start_output, self.obs.start_record)

    def _start_output(self, operation):
        if getattr(self, "_process_change_token", None) is not None:
            raise OBSError("A process change is in progress; try again shortly.")
        if getattr(self.context.uns, "obs_process_suspended", False):
            raise OBSError("Start obs before starting output.")
        if getattr(self.context.uns, "capture_suspended", False):
            raise OBSError("Start capture before starting output.")
        return operation()

    async def hold_output_starts(self, token):
        if not isinstance(token, str) or len(token) != 32:
            raise ValueError("Invalid process change token.")
        async with self._output_lock:
            current = getattr(self, "_process_change_token", None)
            if current is not None and current != token:
                raise OBSError("Another process change is in progress.")
            self._process_change_token = token
            return {"held": True}

    async def release_output_starts(self, token):
        if not isinstance(token, str) or len(token) != 32:
            raise ValueError("Invalid process change token.")
        async with self._output_lock:
            if getattr(self, "_process_change_token", None) == token:
                self._process_change_token = None
            return {"released": True}

    async def stop_record(self):
        return await self._output(self.obs.stop_record)

    @staticmethod
    def _systemctl(*arguments):
        try:
            result = subprocess.run(
                ["systemctl", "--no-ask-password", *arguments],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise OBSError("OBS service control failed or timed out.") from error
        if result.returncode:
            raise OBSError("OBS service control failed; check systemd permissions.")
        return result.stdout.strip()

    def _unit_state(self):
        output = self._systemctl(
            "show", "-p", "LoadState", "-p", "ActiveState", OBS_UNIT
        )
        fields = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
        if fields.get("LoadState") != "loaded" or fields.get("ActiveState") not in {
            "active",
            "inactive",
            "failed",
        }:
            raise OBSError("The OBS systemd service is unavailable or changing state.")
        return fields["ActiveState"]

    def _process_state(self):
        state = self._unit_state()
        if state == "active":
            return {"closed": False}
        if self.obs.host not in ("127.0.0.1", "::1", "localhost"):
            raise OBSError("Cannot confirm that a remote OBS instance is closed.")
        try:
            with socket.create_connection((self.obs.host, self.obs.port), timeout=2):
                return {"closed": False}
        except ConnectionRefusedError:
            try:
                processes = subprocess.run(
                    ["pgrep", "-x", "obs|obs-studio"],
                    capture_output=True,
                    timeout=5,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                raise OBSError("OBS process state could not be confirmed.") from error
            if processes.returncode == 0:
                return {"closed": False}
            if processes.returncode != 1:
                raise OBSError("OBS process state could not be confirmed.")
            return {"closed": True}
        except OSError as error:
            raise OBSError("OBS process state could not be confirmed.") from error

    async def process_state(self):
        return await asyncio.to_thread(self._process_state)

    def _check_process_stop(self):
        state = self._unit_state()
        if state in {"inactive", "failed"}:
            if not self._process_state()["closed"]:
                raise OBSError("OBS is running outside the managed service.")
            return
        status = self.obs.status()
        if (
            type(status.get("streaming")) is not bool
            or type(status.get("recording")) is not bool
        ):
            raise OBSError("OBS output state could not be confirmed.")
        if status["streaming"] or status["recording"]:
            raise OBSError("Stop streaming and recording before closing OBS.")

    async def check_process_stop(self):
        await self._output(self._check_process_stop)

    def _set_process(self, running):
        state = self._unit_state()
        if state in {"inactive", "failed"}:
            if not self._process_state()["closed"]:
                raise OBSError("OBS is running outside the managed service.")
            if not running:
                return {"running": False}
            self._systemctl("start", OBS_UNIT)
            if self._unit_state() != "active":
                raise OBSError("OBS service startup was not confirmed.")
            return {"running": True}
        if running:
            return {"running": True}
        status = self.obs.status()
        if (
            type(status.get("streaming")) is not bool
            or type(status.get("recording")) is not bool
        ):
            raise OBSError("OBS output state could not be confirmed.")
        if status["streaming"] or status["recording"]:
            raise OBSError("Stop streaming and recording before closing OBS.")
        self._systemctl("stop", OBS_UNIT)
        if self._unit_state() != "inactive":
            raise OBSError("OBS service shutdown was not confirmed.")
        return {"running": False}

    async def set_process(self, running):
        if type(running) is not bool:
            raise ValueError("Running must be a boolean.")

        async def prepare():
            if (
                running
                and "LibrarianDaemon" in getattr(self.context, "_endpoints", {})
                and await asyncio.to_thread(self._unit_state) in {"inactive", "failed"}
            ):
                try:
                    result = await self.context.request(
                        "LibrarianDaemon", "prepare_gpu_workload", timeout=15
                    )
                except IPCError as error:
                    raise OBSError("Cannot prepare GPU resources for OBS.") from error
                if result != {"prepared": True}:
                    raise OBSError("GPU resource preparation was not confirmed.")

        return await self._output(self._set_process, running, before=prepare)

    async def set_video(self, height, fps):
        """Synchronize the feed and OBS video settings under the output gate."""
        height, fps = self._video_settings(height, fps)
        await self._output(
            self._apply_video,
            height,
            fps,
            before=lambda: self._sync_feed_video(height, fps),
        )

    async def set_stream_key(self, key, bandwidth_test=False, bitrate_kbps=None):
        await self._output(self.obs.set_stream_key, key, bandwidth_test, bitrate_kbps)

    async def screenshot(self, width=1280):
        return await asyncio.to_thread(self.obs.screenshot, width)

    async def source_screenshot(self, source, width, height, image_format="png"):
        return await asyncio.to_thread(
            self.obs.source_screenshot, source, width, height, image_format
        )

    async def play_audio(self, path, volume=1.0):
        return await self._output(self.obs.play_audio, path, volume)

    async def _output(self, operation, *arguments, before=None):
        if self._output_stalled:
            raise OBSError("An OBS output operation is stuck; try again later.")
        await self._output_lock.acquire()
        if self._output_stalled:
            self._output_lock.release()
            raise OBSError("An OBS output operation is stuck; try again later.")

        if before is not None:
            try:
                await before()
            except BaseException:
                self._output_lock.release()
                raise

        gate = threading.Lock()
        state = {"abandoned": False, "started": False}

        def execute():
            with gate:
                if state["abandoned"]:
                    return None
                state["started"] = True
            return operation(*arguments)

        worker = asyncio.create_task(asyncio.to_thread(execute))
        self._output_worker = worker

        def stalled():
            if not worker.done():
                self._output_stalled = True
                logger.error("An OBS output operation is stuck.")

        timer = asyncio.get_running_loop().call_later(
            OUTPUT_WORKER_TIMEOUT_SECONDS, stalled
        )

        def finished(task):
            timer.cancel()
            self._output_worker = None
            self._output_stalled = False
            self._output_lock.release()
            if not task.cancelled():
                task.exception()

        worker.add_done_callback(finished)
        try:
            return await asyncio.wait_for(
                asyncio.shield(worker), OUTPUT_WORKER_TIMEOUT_SECONDS
            )
        except (asyncio.CancelledError, TimeoutError) as error:
            with gate:
                if not state["started"]:
                    state["abandoned"] = True
            if isinstance(error, TimeoutError):
                stalled()
                raise OBSError(
                    "The OBS output operation timed out; its outcome may be uncertain."
                ) from error
            raise

    def _layout_path(self):
        return Path(str(self.context.config.get("obs_layout_file", "obs_layout.yaml")))

    def _apply_layout(self):
        panes = load_layout(self._layout_path())
        config = self.context.config
        feed_port = int(config.get("obs_feed_port", 5000))
        default = int(config.get("web.port", 8000))
        stream_port = int(config.get("web.plugins.cystream.port", default))
        twitch_port = int(config.get("web.plugins.cynthia-twitch.port", default))
        cv_port = int(config.get("web.plugins.cycv.port", default))
        pane_ports = {
            "status": stream_port,
            "stats": stream_port,
            "watermark": stream_port,
            "chat": twitch_port,
            "inputs": twitch_port,
            "ssim": cv_port,
        }
        return self.obs.apply_layout(panes, stream_port, feed_port, pane_ports)

    def _prepare(self, height=None, fps=None):
        self._apply_video(height, fps)
        return self._apply_layout()

    def _video_settings(self, height=None, fps=None):
        uns = self.context.uns
        config = self.context.config
        if height is None:
            try:
                height = parse_height(
                    config.get("obs_height", setting(uns, "obs_height"))
                )
            except ValueError:
                height = setting(uns, "obs_height")
        else:
            height = parse_height(height)
        if fps is None:
            try:
                fps = parse_fps(config.get("obs_fps", setting(uns, "obs_fps")))
            except ValueError:
                fps = setting(uns, "obs_fps")
        else:
            fps = parse_fps(fps)
        return height, fps

    def _apply_video(self, height=None, fps=None):
        height, fps = self._video_settings(height, fps)
        self.obs.set_video(height, fps)

    async def _sync_feed_video(self, height, fps):
        try:
            await self.context.request(
                "OBSFeedDaemon",
                "settings",
                timeout=2,
                obs_height=height,
                obs_fps=fps,
            )
        except (IPCError, TimeoutError, OSError):
            logger.debug("OBS feed unavailable; applying video settings to OBS only.")

    async def apply_layout(self):
        return await self._output(self._apply_layout)

    async def prepare(self, height=None, fps=None):
        height, fps = self._video_settings(height, fps)
        return await self._output(
            self._prepare,
            height,
            fps,
            before=lambda: self._sync_feed_video(height, fps),
        )

    async def run(self):
        poll_task = asyncio.create_task(self._poll_loop())
        sample_task = asyncio.create_task(self._sample_loop())
        overlay_task = asyncio.create_task(self._overlay_loop())
        tasks = (poll_task, sample_task, overlay_task)
        try:
            while self.ns.run:
                watched = set(tasks)
                if self.restart_task is not None:
                    watched.add(self.restart_task)
                done, _ = await asyncio.wait(
                    watched, timeout=0.25, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    await task
                    if task in tasks and self.ns.run:
                        raise RuntimeError("OBS background task exited unexpectedly.")
                    if task is self.restart_task:
                        self.restart_task = None
        finally:
            for task in (poll_task, sample_task, overlay_task, self.restart_task):
                if task is not None:
                    task.cancel()
            await asyncio.gather(
                poll_task,
                sample_task,
                overlay_task,
                *([self.restart_task] if self.restart_task is not None else []),
                return_exceptions=True,
            )

    async def _poll_loop(self):
        while self.ns.run:
            try:
                status = await self.status()
            except OBSError:
                if self.was_connected:
                    logger.info("Lost the OBS connection.")
                self.was_connected = False
                self._prepare_after = None
                self.last_status = None
                await self._set_active(False)
            except Exception:
                logger.exception("OBS poll failed.")
            else:
                self.last_status = status
                active = bool(status["streaming"] or status["recording"])
                await self._set_active(active)
                if self.restart_due(status):
                    self.restart_task = asyncio.create_task(self.restart_stream(status))
                no_signal = await asyncio.to_thread(shows_no_signal, self.context.uns)
                if self.no_signal_due(status, time.monotonic(), no_signal):
                    await self.stop_for_no_signal()
                if not self.was_connected:
                    self.was_connected = True
                    logger.info("Connected to OBS.")
                    self._prepare_after = time.monotonic() + OBS_STARTUP_GRACE_SECONDS
                if (
                    self._prepare_after is not None
                    and time.monotonic() >= self._prepare_after
                ):
                    self._prepare_after = None
                    if not active:
                        try:
                            await self._output(self._apply_video)
                        except (OBSError, LayoutError) as error:
                            logger.warning(
                                "Couldn't prepare OBS video settings: %s", error
                            )
                    if self.obs.connected:
                        await self._apply_layout_quietly()
                    else:
                        self.was_connected = False
            await asyncio.sleep(POLL_SECONDS)

    async def _apply_layout_quietly(self):
        try:
            count = await self.apply_layout()
        except (LayoutError, OBSError) as error:
            logger.warning("Couldn't apply the OBS layout: %s", error)
            return None
        logger.info("Applied the OBS layout (%s panes).", count)
        return count

    def _write_active(self, active):
        try:
            self.context.uns.obs_active = active
            return True
        except (EOFError, OSError):
            return False

    async def _set_active(self, active):
        return await asyncio.to_thread(self._write_active, active)

    def restart_due(self, status):
        if self.restart_task is not None and not self.restart_task.done():
            return False
        hours = float(
            self.context.config.get("twitch_restart_hours", DEFAULT_RESTART_HOURS)
        )
        return (
            hours > 0
            and status["streaming"]
            and status["stream_seconds"] >= hours * 3600
        )

    async def restart_stream(self, status):
        hours = status["stream_seconds"] / 3600
        logger.info("Restarting the stream after %.1f hours.", hours)
        try:
            await self.stop_stream()
            deadline = time.monotonic() + STOP_TIMEOUT_SECONDS
            while (await self.status())["streaming"]:
                if time.monotonic() > deadline:
                    raise OBSError("OBS didn't stop the stream in time.")
                await asyncio.sleep(POLL_SECONDS)
            await self.start_stream()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.exception("Couldn't restart the stream.")
            await self.context.notify(
                f"❌ Couldn't restart the stream after {hours:.0f} hours: {error}",
                alert=True,
            )
            return
        logger.info("Restarted the stream.")
        await self.context.notify(
            f"🔁 Restarted the stream after {hours:.0f} hours "
            "(Twitch ends streams at 48)."
        )

    def no_signal_due(self, status, now, no_signal):
        minutes = float(
            self.context.config.get(
                "twitch_no_signal_stop_minutes", DEFAULT_NO_SIGNAL_STOP_MINUTES
            )
        )
        if minutes <= 0 or not status["streaming"] or not no_signal:
            self.no_signal_since = None
            return False
        if self.restart_task is not None and not self.restart_task.done():
            return False
        if self.no_signal_since is None:
            self.no_signal_since = now
        return now - self.no_signal_since >= minutes * 60

    async def stop_for_no_signal(self):
        minutes = (time.monotonic() - self.no_signal_since) / 60
        self.no_signal_since = None
        logger.warning(
            "Stopping the stream: no capture signal for %.0f minutes.", minutes
        )
        try:
            await self.stop_stream()
        except OBSError as error:
            logger.warning("Couldn't stop the stream: %s", error)
            await self.context.notify(
                f"❌ No capture signal for {minutes:.0f} minutes, "
                f"but stopping the stream failed: {error}",
                alert=True,
            )
            return
        await self.context.notify(
            f"⏹️ Stopped the stream: no capture signal for {minutes:.0f} minutes.",
            alert=True,
        )

    async def _sample_loop(self):
        while self.ns.run:
            if self._auto_sync and self.overlay.active:
                try:
                    await asyncio.to_thread(
                        self.overlay.sample,
                        self.context.resources.get("cycapture.video"),
                    )
                except (EOFError, OSError):
                    await self._reset_overlay()
                except Exception:
                    logger.exception(
                        "Couldn't sample capture for OBS overlay synchronization."
                    )
            await asyncio.sleep(SAMPLE_SECONDS)

    async def _overlay_loop(self):
        while self.ns.run:
            if self._auto_sync:
                try:
                    await asyncio.to_thread(
                        self.overlay.check, self.obs, self.context.uns
                    )
                except (OBSError, EOFError, OSError):
                    await self._reset_overlay()
                except Exception:
                    await self._reset_overlay()
                    logger.exception("Couldn't synchronize the OBS overlays.")
            else:
                await self._reset_overlay()
            await asyncio.sleep(CHECK_SECONDS)

    async def shutdown(self):
        await self._reset_overlay()
        await self._set_active(False)
        try:
            async with asyncio.timeout(SHUTDOWN_TIMEOUT_SECONDS):
                await self._output(self.obs.close)
        except (TimeoutError, OBSError):
            logger.warning("OBS controller did not close in time.")

    async def configured(self):
        self._auto_sync = bool(self.context.config.get("obs_auto_sync", True))
        if not self._auto_sync:
            await self._reset_overlay()

    async def _reset_overlay(self):
        await asyncio.to_thread(self.overlay.reset, self.context.uns)

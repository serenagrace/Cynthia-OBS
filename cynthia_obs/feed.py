"""Send captured media to OBS over a local feed."""

import logging
import time
from pathlib import Path

from cycapture.encoder import Feed
from cycapture.streamcfg import (
    DEFAULT_OBS_FPS,
    DEFAULT_OBS_HEIGHT,
    parse_fps,
    parse_height,
    setting,
)
from cynthia.daemons.daemon import Daemon
from cynthia.utils.config import Config
from cynthia.utils.log import get_logger

logger = get_logger(__name__, logging.INFO)

OBS_POLL_SECONDS = 2


OBS_PROCESS_NAMES = ("obs", "obs-studio")


def obs_running(proc=Path("/proc")):
    """Whether an OBS Studio process is running."""
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            if (entry / "comm").read_text().strip() in OBS_PROCESS_NAMES:
                return True
        except OSError:
            continue
    return False


class OBSFeedPolicy:
    PROCESS_TARGET = "obsfeed"
    PROCESS_REQUIRES = ("capture",)
    PROCESS_STOP_WITH = ("obs",)
    PROCESS_HIDDEN = True

    def __init__(self, manager, name):
        self.manager = manager
        self.name = name

    async def process_status(self):
        result = await self.manager.request(self.name, "workload_status", timeout=5)
        return {"running": result["running"]}

    async def process_stop(self):
        return await self.manager.request(self.name, "suspend_workload", timeout=15)

    async def process_start(self):
        return await self.manager.request(self.name, "resume_workload", timeout=15)


class OBSFeedDaemon(Daemon):
    """Encode the live frame ring to UDP while OBS is open."""

    IPC_SERVICE = True
    WORKER_IPC = True
    SUSPENDABLE_WORKER = True
    WORKLOAD_NAME = "obsfeed"
    MANAGER_POLICY = OBSFeedPolicy
    CONFIG_SECTION = "obsfeed"
    HOT_CONFIG_KEYS = ("fps", "height")

    @staticmethod
    def feed_arguments(config):
        return (
            feed_mode(config.get("obs_feed", True)),
            int(config.get("obs_feed_port", 5000)),
            str(config.get("obs_feed_bitrate", "50M")),
            max(0, int(config.get("obs_feed_delay_ms", 0))),
        )

    def __init__(self, dman):
        """Read the feed settings and start the feed process."""
        config = dman.context.config

        def loop(ns, uns, ring, audio_ring, native_ring, mode, port, bitrate, delay_ms):
            """Feed frames to ffmpeg whenever OBS is running; idle otherwise."""
            # Runs at the bot's normal priority, above the web feed, since OBS
            # depends on it; only NXBT outranks it.
            feed = None
            feed_mode_now = None
            last_seq = 0
            last_sent_ns = 0
            next_poll = 0.0
            retry_at = 0.0
            wanted = False
            while ns.run:
                now = time.monotonic()
                if now >= next_poll:
                    next_poll = now + OBS_POLL_SECONDS
                    # After an encoder failure, wait before trying again
                    wanted = now >= retry_at and (
                        mode == "always" or (mode == "auto" and obs_running())
                    )
                native = bool(getattr(uns, "capture_native", False))
                requested = (
                    setting(uns, "obs_fps"),
                    setting(uns, "obs_height"),
                    native,
                )
                if feed is not None and wanted and requested != feed_mode_now:
                    # The resolution or frame rate changed: restart the encoder
                    feed.stop()
                    feed = None
                if wanted and feed is None:
                    feed_mode_now = requested
                    last_seq = 0  # each ring counts its own frames
                    last_sent_ns = 0
                    fps, height, native = requested
                    feed = Feed(
                        port,
                        fps,
                        bitrate,
                        audio_ring,
                        delay_ms,
                        height,
                        native=native,
                        source_ring=native_ring if native else ring,
                    )
                    uns.obs_feeding = True
                    uns.obs_feed_generation = time.monotonic()
                    logger.notice(
                        "Streaming %sp%s %s video and audio to `udp://127.0.0.1:%s`",
                        height,
                        fps,
                        "NV12" if native else "BGR",
                        port,
                    )
                if not wanted and feed is not None:
                    feed.stop()
                    feed = None
                    uns.obs_feeding = False
                    logger.info("OBS closed; stopped the feed.")
                if feed is None:
                    # Nothing to feed; wake up often enough to notice OBS or shutdown
                    time.sleep(0.5)
                    continue
                if feed.proc.poll() is not None:
                    logger.warning(
                        "OBS feed encoder exited: %s",
                        feed.proc.stderr.read().decode(errors="replace").strip(),
                    )
                    feed.stop()
                    feed = None
                    uns.obs_feeding = False
                    wanted = False
                    retry_at = time.monotonic() + 10
                    continue
                claim = (native_ring if feed_mode_now[2] else ring).wait_frame(
                    last_seq, 0.25
                )
                if claim is None:
                    continue
                last_seq = claim.seq
                try:
                    # The card may run faster than this feed; capture times jitter
                    if claim.time_ns - last_sent_ns >= 0.8e9 / feed_mode_now[0]:
                        last_sent_ns = claim.time_ns
                        feed.write_claim(claim)
                finally:
                    claim.release()
            if feed is not None:
                feed.stop()
                uns.obs_feeding = False

        super().__init__(
            dman,
            *self.feed_arguments(config),
            resources=("cycapture.video", "cycapture.audio", "cycapture.native"),
        )
        self.loop = loop
        self.start()

    def worker_arguments(self):
        return self.feed_arguments(self.context.config)

    @property
    def operations(self):
        return {
            "status": self.status,
            "settings": self.settings,
            "restart": self.restart,
        }

    async def status(self):
        return {
            "feeding": bool(getattr(self.context.uns, "obs_feeding", False)),
            "fps": setting(self.context.uns, "obs_fps"),
            "height": setting(self.context.uns, "obs_height"),
        }

    async def settings(self, obs_fps=None, obs_height=None):
        fps = parse_fps(obs_fps) if obs_fps is not None else None
        height = parse_height(obs_height) if obs_height is not None else None
        if fps is not None:
            self.context.uns.obs_fps = fps
        if height is not None:
            self.context.uns.obs_height = height
        return await self.status()

    async def restart(self):
        await self.restart_worker()
        return {"restarted": True}

    async def configured(self, previous):
        config = self.context.config
        fps = parse_fps(config.get("obs_fps", DEFAULT_OBS_FPS))
        height = parse_height(config.get("obs_height", DEFAULT_OBS_HEIGHT))
        await self.settings(obs_fps=fps, obs_height=height)
        if (
            self.feed_arguments(Config(previous, registry=config.registry))
            != self.worker_arguments()
        ):
            await self.restart_worker()
        supported = {"enabled", "port", "bitrate", "delay_ms", "fps", "height"}
        before = self._settings.get("obsfeed", {})
        after = config.dict().get("obsfeed", {})
        return {
            "restart_required": {k: v for k, v in before.items() if k not in supported}
            != {k: v for k, v in after.items() if k not in supported}
        }


def feed_mode(value):
    """Normalize `obs_feed`: "auto" (follow OBS), "always", or "off"."""
    if isinstance(value, str):
        value = value.strip().lower()
        if value == "always":
            return "always"
        if value in ("false", "off", "no", "0"):
            return "off"
        return "auto"
    return "auto" if value else "off"

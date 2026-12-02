"""Measure OBS playback delay against frames from the capture ring."""

import logging
import time
from collections import deque
from statistics import median

import cv2
import numpy

from .control import OBSError
from .layout import OBS_SYNC_MAX_DELAY_MS, VIDEO_SOURCE

logger = logging.getLogger(__name__)

SAMPLE_SECONDS = 1 / 30
CHECK_SECONDS = 5
THUMB_SIZE = (96, 54)
MATCH_ERROR = 8.0
MATCH_MARGIN = 0.75
MATCH_SPREAD_SECONDS = 0.25
CONFIRM_SAMPLES = 3
ESTIMATE_WINDOW = 5
ESTIMATE_TTL_SECONDS = 60
DEADBAND_MS = 100
MAX_STEP_MS = 250


def thumbnail(frame):
    """Reduce a BGR capture or screenshot to a small grayscale comparison image."""
    small = cv2.resize(frame, THUMB_SIZE, interpolation=cv2.INTER_AREA)
    return cv2.cvtColor(small, cv2.COLOR_BGR2GRAY).astype(numpy.float32)


def match_delay(samples, encoded_image, now):
    """Return video age in milliseconds only for an unambiguous recent match."""
    if not samples:
        return None
    frame = cv2.imdecode(numpy.frombuffer(encoded_image, numpy.uint8), cv2.IMREAD_COLOR)
    if frame is None:
        return None
    target = thumbnail(frame)
    stamps = numpy.array([stamp for stamp, _ in samples])
    errors = numpy.array([numpy.abs(image - target).mean() for _, image in samples])
    best = int(errors.argmin())
    if errors[best] > MATCH_ERROR:
        return None
    matches = stamps[errors <= errors[best] + MATCH_MARGIN]
    if matches.max() - matches.min() > MATCH_SPREAD_SECONDS:
        return None
    if best == 0 or best == len(samples) - 1:
        return None
    delay_ms = (now - stamps[best]) * 1000
    return delay_ms if 0 <= delay_ms <= OBS_SYNC_MAX_DELAY_MS else None


class OverlaySync:
    """Bounded capture history and stable delay correction state."""

    def __init__(self, config):
        self.config = config
        self.frames = deque(
            maxlen=int(OBS_SYNC_MAX_DELAY_MS / 1000 / SAMPLE_SECONDS) + 20
        )
        self.estimates = deque(maxlen=ESTIMATE_WINDOW)
        self.last_seq = 0
        self.last_cursor = None
        self.generation = None
        self.delay_ms = None
        self.active = False

    def reset(self, uns):
        """Discard measurements when OBS's feed stops or is recreated."""
        self.active = False
        self.frames.clear()
        self.estimates.clear()
        self.last_cursor = None
        self.delay_ms = None
        try:
            uns.obs_overlay_sync = None
        except (AttributeError, EOFError, OSError):
            pass

    def capture(self, ring):
        """Copy a tiny ring image and release its shared slot immediately."""
        claim = ring.wait_frame(self.last_seq, 0)
        if claim is None:
            return None
        try:
            age = (time.time_ns() - claim.time_ns) / 1e9
            if not 0 <= age < 1:
                return None
            return claim.seq, time.monotonic() - age, thumbnail(claim.frame)
        finally:
            claim.release()

    def sample(self, ring):
        """Append one fresh capture thumbnail, if available."""
        if not self.active:
            return
        captured = self.capture(ring)
        if captured is not None and self.active:
            self.last_seq, stamp, image = captured
            self.frames.append((stamp, image))

    def observe(self, delay_ms, now=None):
        """Confirm stable measurements and slew toward them without timing jitter."""
        now = time.monotonic() if now is None else now
        while self.estimates and now - self.estimates[0][0] > ESTIMATE_TTL_SECONDS:
            self.estimates.popleft()
        if delay_ms is None:
            return
        self.estimates.append((now, delay_ms))
        values = [value for _, value in self.estimates]
        middle = median(values)
        agreeing = [
            value
            for value in values
            if abs(value - middle) <= MATCH_SPREAD_SECONDS * 1000 / 2
        ]
        if len(agreeing) < CONFIRM_SAMPLES:
            return
        target = median(agreeing)
        current = self.delay_ms
        if current is None:
            current = max(
                0,
                float(self.config.get("obs_feed_delay_ms", 0))
                + float(self.config.get("obs_overlay_lag_ms", 0)),
            )
        if abs(target - current) < DEADBAND_MS:
            self.delay_ms = current
            return
        self.delay_ms = current + max(-MAX_STEP_MS, min(MAX_STEP_MS, target - current))
        logger.info(
            "OBS overlay delay %.0f -> %.0f ms (measured video age %.0f ms).",
            current,
            self.delay_ms,
            target,
        )

    def publish(self, uns):
        """Publish the latest correction for stream consumers."""
        if self.delay_ms is None:
            return
        try:
            uns.obs_overlay_sync = {
                "delay_ms": self.delay_ms,
                "at": time.monotonic(),
            }
        except (AttributeError, EOFError, OSError):
            pass

    def check(self, obs, uns):
        """Read an OBS screenshot and update the estimated overlay delay."""
        try:
            status = obs.status()
            if not (status["streaming"] or status["recording"]):
                self.reset(uns)
                return
            media = obs.call("get_media_input_status", VIDEO_SOURCE)
            generation = getattr(uns, "obs_feed_generation", None)
            if media.media_state != "OBS_MEDIA_STATE_PLAYING":
                self.reset(uns)
                return
            if generation != self.generation or (
                self.last_cursor is not None and media.media_cursor < self.last_cursor
            ):
                self.reset(uns)
            self.generation = generation
            self.last_cursor = media.media_cursor
            self.active = True
            samples = tuple(self.frames)
            started = time.monotonic()
            image = obs.source_screenshot(VIDEO_SOURCE, 960, 540, "jpg")
            finished = time.monotonic()
            delay = None
            if finished - started <= 0.25:
                delay = match_delay(samples, image, (started + finished) / 2)
            self.observe(delay)
            self.publish(uns)
        except (OBSError, EOFError, OSError):
            self.reset(uns)
        except Exception:
            self.reset(uns)
            logger.exception("Couldn't synchronize the OBS overlays.")

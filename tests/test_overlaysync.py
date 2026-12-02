import time
from types import SimpleNamespace
from unittest.mock import Mock

import cv2
import numpy
import pytest
from cycapture.frames import FrameRing

from cynthia_obs.control import OBSError
from cynthia_obs.layout import overlay_delay_ms
from cynthia_obs.overlaysync import OverlaySync, match_delay, thumbnail


def image(seed):
    """Make deterministic, distinct low-frequency content like a moving game scene."""
    rng = numpy.random.default_rng(seed)
    small = rng.integers(30, 220, (27, 48, 3), dtype=numpy.uint8)
    return cv2.resize(small, (192, 108), interpolation=cv2.INTER_NEAREST)


def encoded(frame):
    """Encode an image exactly as the OBS screenshot API does."""
    return cv2.imencode(".png", frame)[1].tobytes()


def sync():
    return OverlaySync({"obs_feed_delay_ms": 1000, "obs_overlay_lag_ms": 1700})


def fake_obs():
    obs = Mock()
    obs.status.return_value = {"streaming": True, "recording": False}
    obs.call.return_value = SimpleNamespace(
        media_state="OBS_MEDIA_STATE_PLAYING", media_cursor=10000
    )
    obs.source_screenshot.return_value = encoded(image(1))
    return obs


def test_image_matching_measures_drift_in_both_directions():
    samples = [(i / 10, thumbnail(image(i))) for i in range(100)]
    screenshot = encoded(image(75))
    assert match_delay(samples, screenshot, 10) == pytest.approx(2500)
    assert match_delay(samples, screenshot, 11) == pytest.approx(3500)
    assert match_delay(samples, screenshot, 9) == pytest.approx(1500)
    compressed = cv2.imencode(".jpg", image(75), [cv2.IMWRITE_JPEG_QUALITY, 85])[1]
    assert match_delay(samples, compressed.tobytes(), 10) == pytest.approx(2500)


def test_matching_ignores_static_repeating_unrelated_and_out_of_range_images():
    samples = [(i / 10, thumbnail(image(i))) for i in range(100)]
    screenshot = encoded(image(75))
    assert match_delay(samples, encoded(image(200)), 10) is None
    assert match_delay(samples, b"not a PNG", 10) is None
    assert match_delay(samples, screenshot, 20) is None
    assert match_delay([], screenshot, 10) is None
    assert match_delay(samples, encoded(image(0)), 10) is None
    static = [(i / 10, thumbnail(image(75))) for i in range(100)]
    assert match_delay(static, screenshot, 10) is None
    samples[25] = (2.5, thumbnail(image(75)))
    assert match_delay(samples, screenshot, 10) is None


def test_correction_requires_consistent_matches_and_is_bounded():
    estimate = sync()
    estimate.observe(3500, now=0)
    estimate.observe(3500, now=5)
    assert estimate.delay_ms is None
    estimate.observe(None, now=10)
    estimate.observe(3500, now=15)
    assert estimate.delay_ms == 2950
    estimate.observe(5200, now=20)
    assert estimate.delay_ms == 3200
    estimate.estimates.clear()
    for i in range(3):
        estimate.observe(2000, now=25 + i * 5)
    assert estimate.delay_ms == 2950
    estimate.estimates.clear()
    for i in range(3):
        estimate.observe(2900, now=40 + i * 5)
    assert estimate.delay_ms == 2950


def test_old_matches_expire_before_confirming():
    estimate = sync()
    estimate.observe(3500, now=0)
    estimate.observe(3500, now=5)
    estimate.observe(3500, now=70)
    assert estimate.delay_ms is None


def test_capture_releases_ring_claim_and_preserves_capture_time():
    estimate = sync()
    ring = FrameRing((108, 192, 3))
    try:
        assert estimate.capture(ring) is None
        slot = ring.begin_write()
        ring.view(slot)[:] = image(1)
        ring.end_write(slot, time.time_ns() - 200_000_000, 1)
        before = time.monotonic()
        seq, stamp, thumb = estimate.capture(ring)
        assert seq == 1
        assert before - 0.3 < stamp < before - 0.1
        assert thumb.shape == (54, 96)
        assert all(claims == 0 for claims in ring._claims)
    finally:
        ring.close(unlink=True)


def test_checker_publishes_matched_delay_and_resets_after_encoder_recreation():
    estimate = sync()
    uns = SimpleNamespace(obs_feed_generation=1, obs_overlay_sync=None)
    obs = fake_obs()
    estimate.generation = 1
    now = time.monotonic()
    estimate.frames.extend((now - 5 + i / 10, thumbnail(image(i))) for i in range(50))
    obs.source_screenshot.return_value = encoded(image(15))

    for _ in range(3):
        estimate.check(obs, uns)

    assert uns.obs_overlay_sync["delay_ms"] == pytest.approx(2950)
    assert time.monotonic() - uns.obs_overlay_sync["at"] < 1
    assert estimate.active
    uns.obs_feed_generation = 2
    estimate.check(obs, uns)
    assert uns.obs_overlay_sync is None
    assert not estimate.frames


@pytest.mark.parametrize("failure", ["offline", "disconnected", "restarted"])
def test_checker_restores_fallback_when_obs_is_unavailable_or_restarts(failure):
    estimate = sync()
    uns = SimpleNamespace(obs_feed_generation=1, obs_overlay_sync=None)
    estimate.delay_ms = 3500
    estimate.last_cursor = 20000
    estimate.generation = 1
    uns.obs_overlay_sync = {"delay_ms": 3500, "at": time.monotonic()}
    obs = fake_obs()
    if failure == "offline":
        obs.status.return_value = {"streaming": False, "recording": False}
    elif failure == "disconnected":
        obs.status.side_effect = OBSError("offline")
    elif failure == "restarted":
        uns.obs_feed_generation = 2
        obs.call.return_value = SimpleNamespace(
            media_state="OBS_MEDIA_STATE_PLAYING", media_cursor=1
        )
    estimate.check(obs, uns)
    assert uns.obs_overlay_sync is None
    assert estimate.delay_ms is None


def test_stale_measurements_use_configured_fallback():
    state = SimpleNamespace(obs_overlay_sync=None)
    assert overlay_delay_ms(state, 2700) == 2700
    state.obs_overlay_sync = {"delay_ms": 3400, "at": time.monotonic()}
    assert overlay_delay_ms(state, 2700) == 3400
    state.obs_overlay_sync["at"] -= 31
    assert overlay_delay_ms(state, 2700) == 2700

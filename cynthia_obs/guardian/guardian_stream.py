"""Independent, synchronous OBS stream safety controller.

Call tick in one serialized worker, with ``now`` as Unix epoch seconds. The
supervisor sets stream_resume_pending on a boot change only when prior live
intent is confirmed. State.update must serialize concurrent writers. The OBS
factory must configure finite connection/request timeouts; terminate_obs must
stop only the supervised OBS unit. Reports contain codes, never exception text.
Unsafe reports distinguish ``obs_unavailable`` from ``unsafe_configuration``,
``unsafe_state``, ``obs_control_error``, ``obs_request_error``,
``obs_mutation_uncertain``, ``stop_uncertain``, and ``guardian_error``.
An unavailable websocket alone does not establish a host failure; escalation
requires independent service evidence.

``event_factory``, when supplied, creates an obsws_python.EventClient subscribed
to input and scene events with finite connection timeout. It remains connected across
ticks; call close() when the worker exits. Reports include ``audio_review``
and ``audio_desired`` when the owner must review affected inputs. Outstanding
desired mute states also persist in ``stream_audio_review``.

OBS does not expose atomic compare-and-set or an actor on events. Matching
expected events enables best-effort restoration, but an indistinguishable owner
race may be mistaken for a guardian change. Gaps and detectable ambiguities
leave affected inputs muted or scenes unchanged and request owner review.
Reports describe observed state, not continuous guarantees.
Interrupted side effects are reconciled, never blindly repeated.
"""

import logging
import math

from obsws_python.error import OBSSDKError, OBSSDKRequestError, OBSSDKTimeoutError
from websocket import WebSocketConnectionClosedException, WebSocketTimeoutException

from cynthia_obs.guardian.guardian_obs import (
    BRB_SCENE,
    GuardianOBS,
    MuteMonitor,
    UnsafeConfiguration,
    UnsafeScene,
)
from cynthia_obs.guardian.guardian_policy import StreamGuard

OBS_OUTAGE_SECONDS = 10
OBS_RESUME_STARTUP_SECONDS = 120


class ObservationFailed(Exception):
    """A read-only OBS connection or observation could not be completed."""


class ObsControlError(Exception):
    """OBS control failed in a way that may be configuration or authentication."""


class StreamGuardian:
    """Coordinate persisted stream intent, OBS containment, and recovery."""

    def __init__(self, state, obs_factory, terminate_obs, event_factory=None):
        # obsws-python logs connection passwords at INFO in this logger.
        logging.getLogger("obsws_python.baseclient").setLevel(logging.WARNING)
        logging.getLogger("obsws_python.events").setLevel(logging.WARNING)
        self.state = state
        self.obs_factory = obs_factory
        self.terminate_obs = terminate_obs
        self.monitor = MuteMonitor(state, event_factory)
        self.audio_desired = {}
        self.scene_review = None
        self.guard = StreamGuard()
        self._terminated = False
        self._termination_reason = None
        self.report = {"status": "unknown", "action": "none"}

    def _report(self, status, action="none", reason=None):
        if status not in ("unknown", "unsafe"):
            changes = {
                key: None
                for key in (
                    "stream_obs_unavailable_at",
                    "stream_resume_obs_unavailable_at",
                )
                if self.state.data.get(key) is not None
            }
            if changes:
                self.state.update(**changes)
        self.report = {"status": status, "action": action}
        if reason is not None:
            self.report["reason"] = reason
        if status in ("brb", "offline", "live"):
            saved = self.state.data.get("stream_audio_review")
            saved = saved if isinstance(saved, dict) else {}
            desired = {
                name: value
                for name, value in {**saved, **self.audio_desired}.items()
                if isinstance(name, str) and isinstance(value, bool)
            }
            if desired:
                self.report["audio_review"] = sorted(desired)
                self.report["audio_desired"] = desired
            scene = self.scene_review or self.state.data.get("stream_scene_review")
            if isinstance(scene, str) and scene:
                self.report["scene_review"] = scene
        return self.report.copy()

    def close(self):
        """Stop the persistent OBS event worker when the guardian exits."""
        self.monitor.close()

    def confirm_live(self):
        """Check the current stream state without changing OBS."""
        client = self.obs_factory()
        try:
            return GuardianOBS(client, self.state).status()
        finally:
            client.disconnect()

    def _review_audio(self, audio):
        self.audio_desired = {
            name: item.get("desired")
            for name, item in audio.items()
            if item.get("ambiguous") and isinstance(item.get("desired"), bool)
        }

    def _persist_audio_review(self):
        if self.audio_desired:
            previous = self.state.data.get("stream_audio_review")
            if not isinstance(previous, dict):
                previous = {}
            self.state.update(stream_audio_review={**previous, **self.audio_desired})

    def _archive_audio(self):
        if isinstance(self.state.data.get("brb"), dict):
            self._review_audio(self.monitor.process())
            self._persist_audio_review()
            self._review_scene()
            if self.scene_review:
                self.state.update(stream_scene_review=self.scene_review)

    def _review_scene(self):
        brb = self.state.data.get("brb")
        if isinstance(brb, dict) and (
            not isinstance(brb.get("scene_monitor"), dict)
            or brb["scene_monitor"].get("ambiguous", True)
        ):
            self.scene_review = brb.get("previous_scene")
        else:
            self.scene_review = None

    @staticmethod
    def _observe(operation, *, connecting=False):
        try:
            return operation()
        except WebSocketConnectionClosedException as error:
            if connecting:
                raise ObsControlError from error
            raise ObservationFailed from error
        except (
            OSError,
            TimeoutError,
            OBSSDKTimeoutError,
            WebSocketTimeoutException,
        ) as error:
            raise ObservationFailed from error
        except (OBSSDKError, UnsafeScene):
            raise

    def _observation_failed(self, now, *, startup=False):
        if self._terminated:
            return self._fail()
        try:
            key = (
                "stream_resume_obs_unavailable_at"
                if startup
                else "stream_obs_unavailable_at"
            )
            limit = OBS_RESUME_STARTUP_SECONDS if startup else OBS_OUTAGE_SECONDS
            since = self.state.data.get(key)
            if since is None:
                self.state.update(**{key: now})
                return self._report("unknown", "obs_retry")
            if (
                not isinstance(since, (float, int))
                or isinstance(since, bool)
                or not math.isfinite(since)
                or since < 0
                or now < since
                or now - since >= limit
            ):
                if startup:
                    self.state.update(
                        stream_resume_pending=False,
                        stream_live_intent=False,
                        stream_resume_obs_unavailable_at=None,
                    )
                return self._fail("obs_unavailable")
            return self._report("unknown", "obs_retry")
        except Exception:
            return self._fail("guardian_error")

    def _fail(self, reason="unsafe_state"):
        if self._terminated:
            return self._report(
                "unsafe", "termination_already_requested", self._termination_reason
            )
        self._terminated = True
        self._termination_reason = reason
        try:
            self.terminate_obs()
        except Exception:
            return self._report("unsafe", "termination_failed", reason)
        return self._report("unsafe", "terminate_obs", reason)

    def tick(self, *, now, healthy, shutdown=False, resume=False):
        """Poll and act once; returns {'status': code, 'action': code}.

        ``healthy`` is True/False or None (unknown). Unknown never confirms
        recovery or begins the ten-second failure timer. ``shutdown`` revokes
        start intent before stopping live output and confirming it stopped.
        Read-only OBS outages return ``unknown/obs_retry`` for up to ten
        seconds, or 120 seconds for authorized boot recovery with no pending
        start; callers must continue ticking, including during shutdown.
        A pending resume is consumed only after safety is confirmed or refused.
        """
        client = None
        may_be_live = True
        mutation = False
        try:
            if (
                not isinstance(now, (float, int))
                or isinstance(now, bool)
                or not math.isfinite(now)
                or now < 0
            ):
                raise ValueError("Invalid epoch")
            if healthy is not None and not isinstance(healthy, bool):
                raise ValueError("Invalid health")
            if shutdown:
                self.state.update(
                    stream_live_intent=False,
                    stream_resume_pending=False,
                    stream_start_pending=False,
                    stream_failed_at=None,
                    stream_resume_obs_unavailable_at=None,
                )
                self.guard.resolved()
            client = self._observe(self.obs_factory, connecting=True)
            obs = GuardianOBS(client, self.state, self.monitor)
            streaming = self._observe(obs.status)
            may_be_live = streaming
            if streaming and self._terminated:
                return self._fail()
            if not streaming:
                self._terminated = False
                self._termination_reason = None
            brb = self.state.data.get("brb")
            if brb is None:
                self.audio_desired = {}
                self.scene_review = None
            pending = self.state.data.get("stream_resume_pending") is True
            starting = self.state.data.get("stream_start_pending") is True
            stop_pending = self.state.data.get("stream_stop_pending") is True
            if shutdown:
                if streaming:
                    if stop_pending or (
                        isinstance(brb, dict) and brb.get("phase") == "stopping"
                    ):
                        return self._fail("stop_uncertain")
                    self.state.update(stream_stop_pending=True)
                    mutation = True
                    client.stop_stream()
                    if obs.status():
                        raise UnsafeScene("Stop not confirmed")
                    mutation = False
                self._archive_audio()
                self.state.update(stream_stop_pending=False, brb=None)
                return self._report(
                    "offline", "stopped" if streaming else "already_offline"
                )
            if stop_pending:
                if streaming:
                    return self._fail("stop_uncertain")
                self._archive_audio()
                self.state.update(
                    stream_stop_pending=False,
                    stream_live_intent=False,
                    stream_resume_pending=False,
                    stream_start_pending=False,
                    stream_failed_at=None,
                    brb=None,
                )
                self.guard.resolved()
                return self._report("offline", "stop_reconciled")
            if brb is not None:
                if (
                    not isinstance(brb, dict)
                    or not isinstance(brb.get("at"), (int, float))
                    or isinstance(brb.get("at"), bool)
                    or not math.isfinite(brb["at"])
                    or brb["at"] < 0
                    or brb.get("phase")
                    not in ("entering", "active", "restoring", "stopping")
                    or not isinstance(brb.get("previous_scene"), str)
                    or not brb["previous_scene"]
                    or brb["previous_scene"] == BRB_SCENE
                ):
                    raise UnsafeScene("Invalid persisted incident")
                self.guard.entered_brb(brb["at"], brb["previous_scene"])
            else:
                self.guard.brb_at = None
                self.guard.previous_scene = None

            if not streaming:
                self.guard.failed_at = None
                if self.state.data.get("stream_failed_at") is not None:
                    self.state.update(stream_failed_at=None)
                if starting:
                    # Start may have executed before a crash; never retry it.
                    self.state.update(
                        stream_start_pending=False,
                        stream_resume_pending=False,
                        stream_live_intent=False,
                    )
                    return self._report("offline", "resume_interrupted")
                if (
                    resume
                    and pending
                    and self.state.data.get("stream_live_intent") is True
                ):
                    mutation = True
                    obs.enter_brb(now)
                    self._review_audio(self.monitor.process())
                    self._review_scene()
                    self.state.update(stream_start_pending=True)
                    may_be_live = True
                    client.start_stream()
                    if not obs.status():
                        raise UnsafeScene("Start not confirmed")
                    obs.verify_brb()
                    mutation = False
                    self.state.update(
                        stream_start_pending=False,
                        stream_resume_pending=False,
                        stream_live_intent=True,
                    )
                    return self._report("brb", "resumed")
                if pending:
                    if not resume:
                        return self._report("offline", "resume_pending")
                    self.state.update(
                        stream_resume_pending=False, stream_live_intent=False
                    )
                    return self._report("offline", "resume_refused")
                if (
                    self.state.data.get("stream_live_intent") is not False
                    or brb is not None
                ):
                    self._archive_audio()
                    self.state.update(stream_live_intent=False, brb=None)
                self.guard.resolved()
                return self._report("offline")

            if starting:
                mutation = True
                self._review_audio(self.monitor.maintain(obs))
                self._review_scene()
                obs.verify_brb()
                mutation = False
                self.state.update(
                    stream_start_pending=False,
                    stream_resume_pending=False,
                    stream_live_intent=True,
                )
                return self._report("brb", "resume_reconciled")
            if brb and brb["phase"] == "stopping":
                return self._fail("stop_uncertain")
            if self.state.data.get("stream_live_intent") is not True:
                self.state.update(stream_live_intent=True)
            if pending:
                self.state.update(stream_resume_pending=False)
            failed_at = self.state.data.get("stream_failed_at")
            if failed_at is not None and (
                not isinstance(failed_at, (int, float))
                or isinstance(failed_at, bool)
                or not math.isfinite(failed_at)
                or failed_at < 0
            ):
                raise UnsafeScene("Invalid persisted failure timestamp")
            self.guard.failed_at = failed_at
            scene = self._observe(obs.scene) if brb else None
            action = self.guard.observe(
                now, streaming=True, healthy=healthy, scene=scene, brb_scene=BRB_SCENE
            )
            if self.guard.failed_at != failed_at:
                self.state.update(stream_failed_at=self.guard.failed_at)
            if action == "stop":
                self.state.update(
                    stream_live_intent=False,
                    stream_resume_pending=False,
                    stream_failed_at=None,
                    brb={**brb, "phase": "stopping"},
                )
                mutation = True
                client.stop_stream()
                if obs.status():
                    raise UnsafeScene("Stop not confirmed")
                mutation = False
                self._archive_audio()
                self.state.update(brb=None)
                self.guard.resolved()
                return self._report("offline", "stopped")
            if action == "brb":
                self.audio_desired = {}
                self.scene_review = None
                mutation = True
                obs.enter_brb(now)
                mutation = False
                self._review_audio(self.monitor.process())
                self._review_scene()
                self.guard.entered_brb(now, self.state.data["brb"]["previous_scene"])
                return self._report("brb", "entered")
            if action in ("restore", "release"):
                mutation = True
                if scene == BRB_SCENE:
                    self._review_audio(self.monitor.maintain(obs))
                else:
                    self._review_audio(self.monitor.process())
                self._persist_audio_review()
                self._review_scene()
                previous_scene = self.state.data["brb"]["previous_scene"]
                result = obs.restore()
                mutation = False
                if result in ("scene_review", "restore_interrupted"):
                    self.scene_review = previous_scene
                if result == "restore_interrupted":
                    self.guard.resolved()
                    return self._report("live", result)
                self.guard.resolved()
                return self._report("live", result)
            if brb:
                mutation = True
                self._review_audio(self.monitor.maintain(obs))
                mutation = False
                self._review_scene()
                self._observe(obs.verify_brb)
                return self._report("brb")
            return self._report("live")
        except ObservationFailed:
            if self.state.data.get("stream_start_pending") is True:
                try:
                    self.state.update(stream_resume_pending=False)
                except Exception:
                    return self._fail("guardian_error")
                return self._fail("obs_mutation_uncertain")
            startup = (
                not shutdown
                and resume
                and self.state.data.get("stream_resume_pending") is True
                and self.state.data.get("stream_live_intent") is True
                and self.state.data.get("stream_stop_pending") is not True
            )
            return self._observation_failed(now, startup=startup)
        except Exception as error:
            # Refuse an unstarted resume; after a possibly issued start, OBS may
            # be live, so stop the supervised service rather than replay it.
            if isinstance(error, UnsafeConfiguration):
                reason = "unsafe_configuration"
            elif isinstance(error, UnsafeScene):
                reason = "obs_mutation_uncertain" if mutation else "unsafe_state"
            elif isinstance(error, OBSSDKRequestError):
                reason = "obs_request_error"
            elif isinstance(error, (OBSSDKError, ObsControlError)):
                reason = "obs_control_error"
            elif mutation:
                reason = "obs_mutation_uncertain"
            else:
                reason = "guardian_error"
            if not may_be_live and not shutdown:
                try:
                    self.state.update(
                        stream_resume_pending=False, stream_live_intent=False
                    )
                except Exception:
                    pass
                return self._report("offline", "resume_refused", reason)
            try:
                if self.state.data.get("stream_resume_pending") is True:
                    self.state.update(stream_resume_pending=False)
            except Exception:
                pass
            return self._fail(reason)
        finally:
            if client is not None:
                try:
                    client.disconnect()
                except Exception:
                    pass

"""Direct OBS safety primitives; these never use Cynthia's OBS daemon.

OBS has no actor ID or compare-and-set. Matching an expected event is a
best-effort correlation: an indistinguishable racing owner change may be
mistaken for the guardian's own. Gaps and detectable races require review.
"""

from collections import Counter, deque
from threading import Condition, Lock
from time import monotonic

from obsws_python.error import OBSSDKRequestError

BRB_SCENE = "Cynthia Guardian BRB"
BACKGROUND = "Cynthia Guardian Background"
LABEL = "Cynthia Guardian Message"


class UnsafeScene(RuntimeError):
    """The guardian cannot verify its standalone scene or audio state."""


class UnsafeConfiguration(UnsafeScene):
    """The configured BRB scene or its sources are not safe."""


class MuteMonitor:
    """Queue mute and program-scene events; state writes use the tick worker."""

    def __init__(self, state, factory=None):
        self.state = state
        self.factory = factory
        self.client = None
        self.lock = Lock()
        self.signal = Condition(self.lock)
        self.events = deque()
        self.gap = False
        self.incident = False
        self.baseline_gap = False
        self.snapshot_scene_ambiguous = False

    def _callback(self, event, kind):
        with self.lock:
            if len(self.events) >= 4096:
                self.gap = True
            elif kind == "mute":
                name = getattr(event, "input_name", None)
                muted = getattr(event, "input_muted", None)
                if not isinstance(name, str) or not isinstance(muted, bool):
                    self.gap = True
                else:
                    self.events.append(("mute", name, muted))
            else:
                name = getattr(event, "scene_name", None)
                if not isinstance(name, str):
                    self.gap = True
                else:
                    self.events.append(("scene", name))
            self.signal.notify_all()

    def connect(self):
        """Connect the event subscription, treating reconnection as a history gap."""
        if self.client is not None and self.client.worker.is_alive():
            return True
        if self.client is not None:
            self.close()
            self.gap = True
        if self.factory is None:
            return False
        client = None
        try:
            client = self.factory()

            def on_input_mute_state_changed(event):
                self._callback(event, "mute")

            def on_current_program_scene_changed(event):
                self._callback(event, "scene")

            if client.base_client.subs & 12 != 12:
                raise UnsafeScene("OBS input and scene events are not subscribed")
            client.callback.register(
                [on_input_mute_state_changed, on_current_program_scene_changed]
            )
            if not client.worker.is_alive():
                client.disconnect()
                return False
            self.client = client
            return True
        except Exception:
            if client is not None:
                try:
                    client.disconnect()
                except Exception:
                    pass
            self.gap = True
            return False

    def close(self):
        """Disconnect the persistent OBS event subscription."""
        client, self.client = self.client, None
        if client is not None:
            try:
                client.disconnect()
            except Exception:
                pass

    def _events(self):
        connected = self.connect()
        with self.lock:
            events = list(self.events)
            self.events.clear()
            gap = self.gap or not connected
            self.gap = False
        return events, gap

    def snapshot(self, audio):
        """Capture prior mute states and flag events racing their observation."""
        events, gap = self._events()
        # Events racing the snapshot cannot be ordered against its reads.
        uncertain = gap or self.baseline_gap or any(e[0] == "mute" for e in events)
        self.snapshot_scene_ambiguous = (
            gap or self.baseline_gap or any(e[0] == "scene" for e in events)
        )
        self.incident = True
        return {
            name: {
                "prior": muted,
                "desired": muted,
                "observed": muted,
                "ambiguous": uncertain,
                "pending": None,
            }
            for name, muted in audio.items()
        }

    def prepare_snapshot(self):
        """Establish an event baseline before reading scene and audio state."""
        _, self.baseline_gap = self._events()

    def _save(self, audio):
        brb = self.state.data.get("brb")
        if isinstance(brb, dict) and brb.get("audio") != audio:
            self.state.update(brb={**brb, "audio": audio})

    def process(self):
        """Reconcile queued events with persisted ownership and desired states."""
        brb = self.state.data.get("brb")
        if not isinstance(brb, dict) or not isinstance(brb.get("audio"), dict):
            return {}
        audio = {name: dict(value) for name, value in brb["audio"].items()}
        scene = dict(brb.get("scene_monitor") or {"ambiguous": True})
        events, gap = self._events()
        if not self.incident:
            # A process restart necessarily lost event history.
            gap = True
            self.incident = True
        if gap:
            for item in audio.values():
                item["ambiguous"] = True
                item["pending"] = None
            scene["ambiguous"] = True
            scene["pending"] = None
            # Buffered callbacks cannot be ordered across a connection gap.
            events = []
        counts = Counter(
            (event[0], event[1] if event[0] == "mute" else "") for event in events
        )
        for event in events:
            if event[0] == "scene":
                if scene.get("pending") == event[1]:
                    scene["pending"] = None
                else:
                    scene["ambiguous"] = True
                scene["observed"] = event[1]
                continue
            _, name, muted = event
            item = audio.get(name)
            if item is None:
                audio[name] = {
                    "prior": None,
                    "desired": muted,
                    "observed": muted,
                    "ambiguous": True,
                    "pending": None,
                }
                continue
            if item.get("pending") is not None:
                if muted != item["pending"]:
                    item["ambiguous"] = True
                    item["desired"] = muted
                else:
                    item["pending"] = None
            elif item.get("observed") == muted:
                item["ambiguous"] = True
            else:
                item["desired"] = muted
            item["observed"] = muted
        if counts[("scene", "")] > 1:
            scene["ambiguous"] = True
        for (kind, name), count in counts.items():
            if kind == "mute" and count > 1:
                audio[name]["ambiguous"] = True
        self._save(audio)
        brb = self.state.data.get("brb")
        if isinstance(brb, dict) and brb.get("scene_monitor") != scene:
            self.state.update(brb={**brb, "scene_monitor": scene})
        return audio

    def scene_pending(self, target=BRB_SCENE, *, require_safe=False):
        """Record an expected scene transition, refusing unsafe restoration."""
        self.process()
        brb = self.state.data["brb"]
        current = brb.get("scene_monitor", {})
        if require_safe and (
            current.get("ambiguous", True)
            or current.get("pending") is not None
            or current.get("observed") != BRB_SCENE
        ):
            return False
        scene = {
            **current,
            "pending": target,
        }
        if current.get("pending") is not None:
            scene["ambiguous"] = True
        self.state.update(brb={**brb, "scene_monitor": scene})
        return True

    def mute(self, client, name):
        """Record an expected mute event before requesting the safety mute."""
        audio = self.process()
        item = audio[name]
        if item.get("pending") is not None:
            item["ambiguous"] = True
        item["pending"] = True
        self._save(audio)
        client.set_input_mute(name, True)

    def maintain(self, obs):
        """Track operator changes and keep all current audio inputs muted."""
        audio = self.process()
        current = obs.audio_state()
        changed = False
        for name, muted in current.items():
            if name not in audio:
                audio[name] = {
                    "prior": None,
                    "desired": muted,
                    "observed": muted,
                    "ambiguous": True,
                    "pending": None,
                }
                changed = True
            elif audio[name].get("observed") != muted:
                if audio[name].get("pending") != muted:
                    audio[name]["ambiguous"] = True
                    audio[name]["desired"] = muted
                audio[name]["observed"] = muted
                changed = True
        if changed:
            self._save(audio)
        for name, muted in current.items():
            if not muted:
                self.mute(obs.client, name)
        if not all(obs.audio_state().values()):
            raise UnsafeScene("OBS still has an unmuted audio source")
        return self.process()

    def settle(self, deadline=None):
        """Wait briefly for expected events and mark unresolved ones ambiguous."""
        while True:
            audio = self.process()
            brb = self.state.data.get("brb")
            scene = brb.get("scene_monitor", {}) if isinstance(brb, dict) else {}
            pending = scene.get("pending") is not None or any(
                item.get("pending") is not None for item in audio.values()
            )
            if not pending or deadline is None or monotonic() >= deadline:
                break
            with self.signal:
                if not self.events and not self.gap:
                    self.signal.wait(max(0, deadline - monotonic()))
        for item in audio.values():
            if item.get("pending") is not None:
                item["ambiguous"] = True
                item["pending"] = None
        self._save(audio)
        brb = self.state.data.get("brb")
        if isinstance(brb, dict):
            scene = dict(brb.get("scene_monitor") or {"ambiguous": True})
            if scene.get("pending") is not None:
                scene["ambiguous"] = True
                scene["pending"] = None
                self.state.update(brb={**brb, "scene_monitor": scene})
        return audio


class GuardianOBS:
    """Apply and verify guardian-owned OBS scene and audio changes."""

    def __init__(self, client, state, monitor=None):
        self.client = client
        self.state = state
        self.monitor = monitor

    def status(self):
        """Return confirmed stream output status or reject an invalid response."""
        active = self.client.get_stream_status().output_active
        if not isinstance(active, bool):
            raise UnsafeScene("Invalid stream status")
        return active

    def scene(self):
        """Return the current OBS program scene name."""
        return self.client.get_current_program_scene().current_program_scene_name

    def ensure_scene(self):
        """Create and verify an opaque, static, filter-free, independent scene."""
        scenes = {item["sceneName"] for item in self.client.get_scene_list().scenes}
        if BRB_SCENE not in scenes:
            names = {item["inputName"] for item in self.client.get_input_list().inputs}
            if names.intersection({BACKGROUND, LABEL}):
                raise UnsafeConfiguration("Guardian input names are already in use")
            self.client.create_scene(BRB_SCENE)
            video = self.client.get_video_settings()
            self.client.create_input(
                BRB_SCENE,
                BACKGROUND,
                "color_source_v3",
                {
                    "color": 0xFF180F19,
                    "width": video.base_width,
                    "height": video.base_height,
                },
                True,
            )
            text = self.client.create_input(
                BRB_SCENE,
                LABEL,
                "text_ft2_source_v2",
                {
                    "text": "Be right back",
                    "font": {"face": "Sans", "size": 72},
                    "color1": 0xFFFFFFFF,
                    "color2": 0xFFFFFFFF,
                },
                True,
            )
            self.client.set_scene_item_transform(
                BRB_SCENE,
                text.scene_item_id,
                {
                    "positionX": video.base_width * 0.1,
                    "positionY": video.base_height * 0.45,
                },
            )
        items = self.client.get_scene_item_list(BRB_SCENE).scene_items
        if (
            len(items) != 2
            or {item["sourceName"] for item in items} != {BACKGROUND, LABEL}
            or any(
                not item["sceneItemEnabled"] or item.get("isGroup", False)
                for item in items
            )
        ):
            raise UnsafeConfiguration("Unexpected guardian scene items")
        for name, kind in (
            (BACKGROUND, "color_source_v3"),
            (LABEL, "text_ft2_source_v2"),
        ):
            settings = self.client.get_input_settings(name)
            if (
                settings.input_kind != kind
                or self.client.get_source_filter_list(name).filters
            ):
                raise UnsafeConfiguration("Unexpected guardian source")
        if self.client.get_source_filter_list(BRB_SCENE).filters:
            raise UnsafeConfiguration("Unexpected guardian scene filter")
        video = self.client.get_video_settings()
        settings = self.client.get_input_settings(BACKGROUND).input_settings
        if (
            settings.get("color") != 0xFF180F19
            or settings.get("width") != video.base_width
            or settings.get("height") != video.base_height
        ):
            raise UnsafeConfiguration("Guardian background is not opaque and full")
        text = self.client.get_input_settings(LABEL).input_settings
        if text.get("text") != "Be right back" or text.get("from_file", False):
            raise UnsafeConfiguration("Guardian text is not static")
        background = next(item for item in items if item["sourceName"] == BACKGROUND)
        transform = self.client.get_scene_item_transform(
            BRB_SCENE, background["sceneItemId"]
        ).scene_item_transform
        if (
            transform.get("positionX") != 0
            or transform.get("positionY") != 0
            or transform.get("rotation") != 0
            or transform.get("scaleX") != 1
            or transform.get("scaleY") != 1
            or transform.get("alignment") != 5
            or transform.get("boundsType") != "OBS_BOUNDS_NONE"
            or any(
                transform.get(k) != 0
                for k in ("cropLeft", "cropRight", "cropTop", "cropBottom")
            )
        ):
            raise UnsafeConfiguration("Guardian background transform is unsafe")

    def audio_state(self):
        """Enumerate all inputs, ignoring only OBS's explicit non-audio error."""
        result = {}
        for item in self.client.get_input_list().inputs:
            name = item["inputName"]
            try:
                muted = self.client.get_input_mute(name).input_muted
            except OBSSDKRequestError as error:
                # 604 also covers other invalid states, not just non-audio.
                if error.code == 604 and "does not support audio" in str(error).lower():
                    continue
                raise
            if not isinstance(muted, bool) or name in result:
                raise UnsafeScene("Invalid audio state")
            result[name] = muted
        return result

    def verify_brb(self):
        """Verify the standalone BRB scene is active with all inputs muted."""
        self.ensure_scene()
        if self.scene() != BRB_SCENE or not all(self.audio_state().values()):
            raise UnsafeScene("Guardian containment was changed")

    def enter_brb(self, now):
        """Persist recovery information before any scene or mute changes."""
        self.ensure_scene()
        previous = self.scene()
        existing = self.state.data.get("brb")
        already_brb = previous == BRB_SCENE
        if already_brb:
            if not isinstance(existing, dict) or not isinstance(
                existing.get("previous_scene"), str
            ):
                raise UnsafeScene("BRB scene is not demonstrably guardian-owned")
            previous = existing["previous_scene"]
        if self.monitor is not None:
            if isinstance(existing, dict) and isinstance(existing.get("audio"), dict):
                self.monitor.connect()
            else:
                self.monitor.prepare_snapshot()
            if self.scene() != (BRB_SCENE if already_brb else previous):
                raise UnsafeScene("Scene changed before audio snapshot")
        audio = self.audio_state()
        if self.monitor is None:
            tracked = None
        elif isinstance(existing, dict) and isinstance(existing.get("audio"), dict):
            tracked = self.monitor.process()
            for name, muted in audio.items():
                if name not in tracked:
                    tracked[name] = {
                        "prior": None,
                        "desired": muted,
                        "observed": muted,
                        "ambiguous": True,
                        "pending": None,
                    }
                else:
                    tracked[name]["observed"] = muted
                    tracked[name]["ambiguous"] = True
                    tracked[name]["pending"] = None
        else:
            tracked = self.monitor.snapshot(audio)
        self.state.update(
            brb={
                "previous_scene": previous,
                "at": now,
                "phase": "entering",
                "audio": tracked,
                "scene_monitor": {
                    "ambiguous": (
                        self.monitor is None
                        or bool(existing)
                        or self.monitor.snapshot_scene_ambiguous
                    ),
                    "pending": None,
                    "observed": BRB_SCENE if already_brb else previous,
                },
            }
        )
        for name, muted in audio.items():
            if not muted:
                if self.monitor is None:
                    self.client.set_input_mute(name, True)
                else:
                    self.monitor.mute(self.client, name)
        expected_scene = BRB_SCENE if already_brb else previous
        if not all(self.audio_state().values()) or self.scene() != expected_scene:
            raise UnsafeScene("Audio or scene changed during containment")
        if not already_brb:
            if self.monitor is not None:
                self.monitor.scene_pending()
            self.client.set_current_program_scene(BRB_SCENE)
        self.verify_brb()
        self.state.update(brb={**self.state.data["brb"], "phase": "active"})

    def restore(self):
        """Restore event-correlated changes once, leaving ambiguities for review."""
        brb = self.state.data.get("brb")
        if not brb:
            return "none"
        previous = brb.get("previous_scene")
        if not isinstance(previous, str) or not previous or previous == BRB_SCENE:
            raise UnsafeScene("Invalid previous scene")
        deadline = monotonic() + 1.0
        audio = self.monitor.settle(deadline) if self.monitor is not None else {}
        brb = self.state.data["brb"]
        if brb.get("phase") == "restoring":
            # Never repeat interrupted requests, whose outcomes are unknown.
            review = {
                name: item["desired"]
                for name, item in audio.items()
                if isinstance(item.get("desired"), bool)
            }
            prior = self.state.data.get("stream_audio_review")
            prior = prior if isinstance(prior, dict) else {}
            self.state.update(
                brb=None,
                stream_scene_review=previous,
                stream_audio_review={**prior, **review},
            )
            return "restore_interrupted"
        current_scene = self.scene()
        scene_state = brb.get("scene_monitor") or {}
        scene_safe = (
            self.monitor is not None
            and self.monitor.incident
            and not scene_state.get("ambiguous", True)
            and scene_state.get("pending") is None
            and scene_state.get("observed") == BRB_SCENE
        )
        self.state.update(brb={**brb, "phase": "restoring"})
        scene_review = current_scene == BRB_SCENE and not scene_safe
        if current_scene == BRB_SCENE and scene_safe:
            # Check once more immediately before the non-atomic request.
            audio = self.monitor.settle(deadline)
            scene_state = self.state.data["brb"]["scene_monitor"]
            if scene_state.get("ambiguous") or self.scene() != BRB_SCENE:
                scene_review = True
            else:
                if not self.monitor.scene_pending(previous, require_safe=True):
                    scene_review = True
                else:
                    self.client.set_current_program_scene(previous)
                    if self.scene() != previous:
                        raise UnsafeScene("Scene restore not confirmed")
                    audio = self.monitor.settle(deadline)
                    scene_review = self.state.data["brb"]["scene_monitor"].get(
                        "ambiguous", True
                    )
        if self.monitor is not None:
            current = self.audio_state()
            audio = self.monitor.settle(deadline)
            for name in audio:
                item = audio[name]
                muted = current.get(name)
                if not isinstance(muted, bool) or muted != item.get("observed"):
                    item["ambiguous"] = True
                    if isinstance(muted, bool):
                        item["desired"] = muted
                if (
                    not item.get("ambiguous", True)
                    and item.get("desired") is False
                    and muted is True
                ):
                    self.monitor._save(audio)
                    audio = self.monitor.settle(deadline)
                    item = audio[name]
                    if item.get("ambiguous", True):
                        continue
                    actual = self.client.get_input_mute(name).input_muted
                    if actual is not True:
                        item["ambiguous"] = True
                        if isinstance(actual, bool):
                            item["desired"] = actual
                        continue
                    audio = self.monitor.settle(deadline)
                    item = audio[name]
                    if (
                        item.get("ambiguous", True)
                        or item.get("desired") is not False
                        or item.get("observed") is not True
                    ):
                        continue
                    item["pending"] = False
                    self.monitor._save(audio)
                    self.client.set_input_mute(name, False)
                    if self.client.get_input_mute(name).input_muted is not False:
                        raise UnsafeScene("Audio restore not confirmed")
                    audio = self.monitor.settle(deadline)
            self.monitor._save(audio)
        review = {
            name: item["desired"]
            for name, item in audio.items()
            if item.get("ambiguous") and isinstance(item.get("desired"), bool)
        }
        changes = {"brb": None}
        if review:
            prior = self.state.data.get("stream_audio_review")
            changes["stream_audio_review"] = {
                **(prior if isinstance(prior, dict) else {}),
                **review,
            }
        if scene_review:
            changes["stream_scene_review"] = previous
        self.state.update(**changes)
        if scene_review:
            return "scene_review"
        return "released" if current_scene != BRB_SCENE else "restored"

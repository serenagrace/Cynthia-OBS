"""Pure elapsed-time decisions for the independent Rowan stream supervisor."""

from dataclasses import dataclass

RECOVERY_SECONDS = 10
BRB_SECONDS = 300


@dataclass
class StreamGuard:
    """Track capture-failure and BRB deadlines without performing OBS actions."""

    failed_at: float | None = None
    brb_at: float | None = None
    previous_scene: str | None = None

    def observe(self, now, *, streaming, healthy, scene, brb_scene):
        """Return the next containment or recovery action, if one is due."""
        if not streaming:
            self.failed_at = None
            return None
        if healthy is True:
            self.failed_at = None
            if self.brb_at is not None:
                return (
                    "restore"
                    if scene == brb_scene and self.previous_scene
                    else "release"
                )
            return None
        if self.brb_at is not None:
            if now < self.brb_at or now - self.brb_at >= BRB_SECONDS:
                return "stop"
            return None
        if healthy is not False:
            self.failed_at = None
            return None
        if self.failed_at is None or now < self.failed_at:
            self.failed_at = now
        if now - self.failed_at >= RECOVERY_SECONDS:
            return "brb"
        return None

    def entered_brb(self, now, previous_scene):
        """Record the start and original scene of a BRB incident."""
        self.brb_at = now
        self.previous_scene = previous_scene

    def resolved(self):
        """Clear the incident after recovery or stream shutdown."""
        self.failed_at = None
        self.brb_at = None
        self.previous_scene = None

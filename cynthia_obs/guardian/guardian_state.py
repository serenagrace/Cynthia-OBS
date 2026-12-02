"""Durable state for the independent Cynthia guardian."""

import fcntl
import json
import math
import os
import tempfile
import threading
import time
import uuid
from pathlib import Path

REBOOT_COOLDOWN = 3600


class StateError(RuntimeError):
    """Guardian state cannot safely be read or saved."""


def acquire_guardian_lock(state_path):
    """Keep the guardian and its emergency fallback from acting concurrently."""
    directory = Path(state_path).parent
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd = os.open(
        directory / "guardian.lock",
        os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW,
        0o600,
    )
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        raise StateError("Another guardian owns the state directory.")
    return fd


class GuardianState:
    """Store recovery intent in a private local directory, not on the drive."""

    def __init__(self, path):
        self._lock = threading.RLock()
        self.path = Path(path)
        if self.path.exists():
            try:
                self.data = json.loads(self.path.read_text())
                if not isinstance(self.data, dict):
                    raise ValueError("state is not a mapping")
                last = self.data.get("last_auto_reboot", 0)
                if (
                    isinstance(last, bool)
                    or not isinstance(last, (int, float))
                    or not math.isfinite(last)
                    or not 0 <= last < 1e12
                ):
                    raise ValueError("invalid reboot timestamp")
                lifecycle = self.data.get("lifecycle")
                if lifecycle is not None and (
                    not isinstance(lifecycle, dict)
                    or lifecycle.get("mode")
                    not in {"running", "restart", "reboot", "shutdown"}
                ):
                    raise ValueError("invalid lifecycle intent")
                if lifecycle is not None:
                    if not isinstance(lifecycle.get("boot_id"), str):
                        raise ValueError("invalid lifecycle boot ID")
                    for key in ("requested_at", "normal_at", "force_at"):
                        value = lifecycle.get(key)
                        if value is not None and (
                            isinstance(value, bool)
                            or not isinstance(value, (int, float))
                            or not math.isfinite(value)
                        ):
                            raise ValueError(f"invalid lifecycle {key}")
                    starts = lifecycle.get("starts", [])
                    if not isinstance(starts, list) or any(
                        isinstance(value, bool)
                        or not isinstance(value, (int, float))
                        or not math.isfinite(value)
                        for value in starts
                    ):
                        raise ValueError("invalid lifecycle starts")
                for key in ("stream_live_intent", "stream_resume_pending"):
                    value = self.data.get(key)
                    if value is not None and type(value) is not bool:
                        raise ValueError(f"invalid {key}")
                notices = self.data.get("notices", [])
                if not isinstance(notices, list) or any(
                    not isinstance(item, dict)
                    or not isinstance(item.get("id"), str)
                    or not isinstance(item.get("text"), str)
                    for item in notices
                ):
                    raise ValueError("invalid notices")
            except (OSError, ValueError, TypeError) as error:
                raise StateError(f"Cannot read guardian state: {error}") from error
        else:
            self.data = {}

    def update(self, **changes):
        """Atomically persist changes before publishing them in memory."""
        with self._lock:
            self._update(changes)

    def _update(self, changes):
        updated = {**self.data, **changes}
        fd = None
        temporary = None
        try:
            self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            fd, temporary = tempfile.mkstemp(
                prefix=f".{self.path.name}.", dir=self.path.parent
            )
            with os.fdopen(fd, "w") as file:
                fd = None
                json.dump(updated, file, allow_nan=False, sort_keys=True)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, self.path)
            temporary = None
            directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except (OSError, TypeError, ValueError) as error:
            raise StateError(f"Cannot persist guardian state: {error}") from error
        finally:
            if fd is not None:
                os.close(fd)
            if temporary is not None:
                os.unlink(temporary)
        self.data = updated

    def reserve_automatic_reboot(self, now=None, **changes):
        """Reserve at most one automatic reboot per hour, across restarts."""
        with self._lock:
            now = time.time() if now is None else now
            last = self.data.get("last_auto_reboot", 0)
            if last and now - last < REBOOT_COOLDOWN:
                return False
            self._update({**changes, "last_auto_reboot": now})
            return True

    def queue_notice(self, text):
        """Retain a bounded owner notification until delivery is acknowledged."""
        with self._lock:
            notices = list(self.data.get("notices") or [])
            notices.append({"id": uuid.uuid4().hex, "text": text})
            self._update({"notices": notices[-50:]})

    def acknowledge_notice(self, notice_id):
        """Remove a delivered notice, including when acknowledged more than once."""
        with self._lock:
            notices = list(self.data.get("notices") or [])
            retained = [notice for notice in notices if notice["id"] != notice_id]
            if len(retained) != len(notices):
                self._update({"notices": retained})

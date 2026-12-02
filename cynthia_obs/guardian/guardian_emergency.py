"""Contain OBS and attempt one rate-limited reboot if the guardian fails."""

import argparse
import asyncio
import logging
import os
import time
from pathlib import Path

from dotenv import dotenv_values
from obsws_python import ReqClient

from cynthia_obs.guardian.guardian_obs import GuardianOBS
from cynthia_obs.guardian.guardian_state import GuardianState, acquire_guardian_lock
from cynthia_obs.guardian.supervisor import (
    CLEANUP_SECONDS,
    REBOOT_FORCE_SECONDS,
    Supervisor,
    SystemServices,
)

logger = logging.getLogger("cynthia.guardian.emergency")


def observe_live(env_file):
    """Read local OBS output status without changing the stream."""
    logging.getLogger("obsws_python.baseclient").setLevel(logging.WARNING)
    values = {**dotenv_values(env_file), **os.environ}
    host = values.get("OBS_WS_HOST") or "127.0.0.1"
    if host not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("Guardian requires a loopback OBS WebSocket host.")
    client = ReqClient(
        host=host,
        port=int(values.get("OBS_WS_PORT") or 4455),
        password=values.get("OBS_WS_PASSWORD") or "",
        timeout=5,
    )
    try:
        return GuardianOBS(client, None).status()
    finally:
        client.disconnect()


def confirm_before_containment(state, probe):
    """Revoke resume intent if live output cannot be confirmed before stopping OBS."""
    lifecycle = dict(state.data.get("lifecycle") or {})
    if lifecycle.get("mode") == "shutdown" or (
        state.data.get("stream_live_intent") is not True
        and lifecycle.get("resume_live") is not True
    ):
        return
    try:
        live = probe() is True
    except Exception:
        logger.warning("Could not confirm live output before OBS containment.")
        live = False
    if not live:
        changes = {"stream_live_intent": False, "stream_resume_pending": False}
        if lifecycle:
            changes["lifecycle"] = {**lifecycle, "resume_live": False}
        state.update(**changes)
        state.queue_notice(
            "OBS live output could not be confirmed before containment; "
            "automatic stream resume was disabled."
        )


async def recover(
    supervisor, *, clock=time.monotonic, sleep=asyncio.sleep, obs_stopped=False
):
    """Contain OBS and honor shutdown or rate-limited reboot intent."""
    services = supervisor.services
    if not obs_stopped:
        try:
            await services.stop_obs()
        except Exception:
            logger.exception("Could not stop the dedicated OBS service.")
    if supervisor.lifecycle.get("mode") == "shutdown":
        deadline = clock() + CLEANUP_SECONDS
        while clock() <= deadline:
            try:
                try:
                    status = await services.bot_state()
                except Exception:
                    logger.warning(
                        "Could not check the bot service state.", exc_info=True
                    )
                    status = "active"
                if status in {"inactive", "failed"}:
                    return
                await supervisor._tick_bot(clock(), status)
                if supervisor.lifecycle.get("phase") == "hard_stopped":
                    return
            except Exception:
                logger.exception("Emergency shutdown attempt failed.")
            await sleep(1)
        return
    if supervisor.lifecycle.get("mode") != "reboot":
        try:
            requested = await supervisor._request_reboot(clock(), automatic=True)
        except Exception:
            if supervisor.lifecycle.get("mode") != "reboot":
                raise
            logger.exception(
                "Could not request graceful bot stop; reboot remains pending."
            )
            requested = True
        if not requested:
            logger.error(
                "Automatic reboot unavailable or cooling down; OBS stop was requested."
            )
            return
    deadline = clock() + CLEANUP_SECONDS + 4 * REBOOT_FORCE_SECONDS
    while clock() < deadline:
        try:
            try:
                status = await services.bot_state()
            except Exception:
                logger.warning("Could not check the bot service state.", exc_info=True)
                status = "unknown"
            await supervisor._tick_reboot(clock(), status)
        except Exception:
            logger.exception("Emergency reboot attempt failed.")
        lifecycle = supervisor.lifecycle
        if (
            lifecycle.get("phase") == "force_sent"
            and lifecycle.get("force_attempts", 0) >= 3
        ):
            return
        await sleep(1)


def main():
    """Run the systemd failure helper under the guardian's exclusive lock."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", default="/var/lib/cynthia-guardian/state.json")
    parser.add_argument("--bot-unit", default="cynthia-bot.service")
    parser.add_argument("--obs-unit", default="cynthia-obs.service")
    parser.add_argument("--env-file", default=".env")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    lock_fd = acquire_guardian_lock(args.state)
    try:
        services = SystemServices(args.bot_unit, args.obs_unit)
        obs_stopped = False
        try:
            state = GuardianState(args.state)
            confirm_before_containment(state, lambda: observe_live(args.env_file))
        finally:
            # Contain OBS even when durable recovery state is unreadable.
            try:
                asyncio.run(services.stop_obs())
                obs_stopped = True
            except Exception:
                logger.exception("Could not stop the dedicated OBS service.")
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        supervisor = Supervisor(state, services, None, boot_id)
        asyncio.run(recover(supervisor, obs_stopped=obs_stopped))
    finally:
        os.close(lock_fd)


if __name__ == "__main__":
    main()

"""Owner commands for OBS video settings, recording, and layout."""

import io
from typing import Optional

import discord
from cycapture.streamcfg import (
    CV_FPS,
    FPS_CHOICES,
    RESOLUTIONS,
    capture_mode,
    fps_names,
    height_names,
    setting,
)
from cynthia.utils.auth import OwnerGroup
from cynthia.utils.embeds import LIVE, OFFLINE, image_embed
from cynthia.utils.ipc import DaemonUnavailable, IPCError
from discord import app_commands

FPS_OPTIONS = [app_commands.Choice(name=f"{f} fps", value=f) for f in FPS_CHOICES]
HEIGHT_OPTIONS = [app_commands.Choice(name=f"{h}p", value=h) for h in RESOLUTIONS]
obs = OwnerGroup(
    name="obs", description="Control OBS: its video mode, recording, layout."
)


async def obs_request(interaction, operation, **arguments):
    try:
        return await interaction.client.dman.request(
            "OBSDaemon", operation, **arguments
        )
    except DaemonUnavailable as error:
        raise app_commands.CheckFailure("The OBS service isn't ready.") from error


def capture_note(interaction):
    height, fps = capture_mode(interaction.client.dman.uns)
    return f"Capture card: {height}p{fps} (CV stays at {CV_FPS} fps)."


async def change(interaction, key, value, label, names):
    if value is None:
        uns = interaction.client.dman.uns
        await interaction.response.send_message(
            f"{label} is `{setting(uns, key)}`. Options: {names}.", ephemeral=True
        )
        return False
    return True


async def change_obs_video(interaction, key, value):
    uns = interaction.client.dman.uns
    if getattr(uns, "obs_active", False):
        await interaction.response.send_message(
            "OBS is streaming or recording; stop it before changing its video mode.",
            ephemeral=True,
        )
        return
    await interaction.response.defer(thinking=True)
    try:
        await interaction.client.dman.request(
            "OBSFeedDaemon", "settings", **{key: value}
        )
    except IPCError as error:
        await interaction.followup.send(f"The stream service isn't ready: {error}")
        return
    interaction.client.config.set(key, value)
    try:
        config = interaction.client.config
        await obs_request(
            interaction,
            "prepare",
            height=config.get("obs_height", setting(uns, "obs_height")),
            fps=config.get("obs_fps", setting(uns, "obs_fps")),
        )
        applied = "Applied to OBS."
    except IPCError as error:
        applied = f"Saved, but OBS wasn't updated: {error}"
    await interaction.followup.send(
        f"OBS is now {setting(uns, 'obs_height')}p{setting(uns, 'obs_fps')}. "
        f"{applied} {capture_note(interaction)}"
    )


@obs.command(name="framerate", description="Show or set the OBS frame rate.")
@app_commands.describe(fps=f"Frames per second ({fps_names()})")
@app_commands.choices(fps=FPS_OPTIONS)
async def obs_framerate(interaction: discord.Interaction, fps: Optional[int] = None):
    """Show or set the OBS frame rate."""
    if await change(interaction, "obs_fps", fps, "OBS frame rate", fps_names()):
        await change_obs_video(interaction, "obs_fps", fps)


@obs.command(name="resolution", description="Show or set the OBS resolution.")
@app_commands.describe(height=f"Height ({height_names()})")
@app_commands.choices(height=HEIGHT_OPTIONS)
async def obs_resolution(
    interaction: discord.Interaction, height: Optional[int] = None
):
    """Show or set the OBS resolution."""
    if await change(
        interaction, "obs_height", height, "OBS resolution", height_names()
    ):
        await change_obs_video(interaction, "obs_height", height)


@obs.command(name="record", description="Start recording in OBS.")
async def obs_record(interaction: discord.Interaction):
    """Prepare OBS's video mode and layout, then start recording."""
    await interaction.response.defer(thinking=True)
    try:
        status = await obs_request(interaction, "status")
        if status["recording"]:
            await interaction.followup.send("OBS is already recording.")
            return
        if not status["streaming"]:
            await obs_request(interaction, "prepare")
        await obs_request(interaction, "start_record")
    except IPCError as error:
        await interaction.followup.send(f"❌ {error}")
        return
    uns = interaction.client.dman.uns
    await interaction.followup.send(
        f"🔴 Recording at {setting(uns, 'obs_height')}p{setting(uns, 'obs_fps')}."
    )


@obs.command(name="process", description="Start or close the managed OBS process.")
async def obs_process(interaction: discord.Interaction, running: bool):
    """Control the systemd-managed OBS process."""
    await interaction.response.defer(thinking=True, ephemeral=True)
    try:
        result = await obs_request(interaction, "set_process", running=running)
    except IPCError as error:
        await interaction.followup.send(f"OBS was not changed: {error}", ephemeral=True)
        return
    await interaction.followup.send(
        "OBS is running." if result["running"] else "OBS is closed.", ephemeral=True
    )


@obs.command(name="stop", description="Stop recording in OBS.")
async def obs_stop(interaction: discord.Interaction):
    """Stop the OBS recording."""
    await interaction.response.defer(thinking=True)
    try:
        path = await obs_request(interaction, "stop_record")
    except IPCError as error:
        await interaction.followup.send(f"❌ {error}")
        return
    await interaction.followup.send(
        "⏹️ Recording stopped." + (f" Saved to `{path}`." if path else "")
    )


@obs.command(name="layout", description="Rebuild the OBS scene from the layout file.")
async def obs_layout(interaction: discord.Interaction):
    """Re-apply the pane layout to OBS."""
    await interaction.response.defer(thinking=True)
    try:
        count = await obs_request(interaction, "apply_layout")
    except IPCError as error:
        await interaction.followup.send(f"❌ {error}")
        return
    await interaction.followup.send(f"Applied the layout: {count} panes.")


@obs.command(name="show", description="Show the current OBS scene.")
async def obs_show(interaction: discord.Interaction):
    """Send a screenshot of what OBS is currently showing."""
    await interaction.response.defer(thinking=True)
    try:
        png = await obs_request(interaction, "screenshot")
        status = await obs_request(interaction, "status")
    except IPCError as error:
        await interaction.followup.send(f"❌ {error}")
        return
    uns = interaction.client.dman.uns
    fields = [
        ("Video mode", f"{setting(uns, 'obs_height')}p{setting(uns, 'obs_fps')}"),
        (
            "Streaming",
            f"🔴 {clock(status['stream_seconds'])}" if status["streaming"] else "No",
        ),
        (
            "Recording",
            f"⏺️ {clock(status['record_seconds'])}" if status["recording"] else "No",
        ),
    ]
    color = LIVE if status["streaming"] else OFFLINE
    embed = image_embed("OBS Scene", "obs.png", color=color, fields=fields)
    await interaction.followup.send(
        embed=embed, file=discord.File(io.BytesIO(png), "obs.png")
    )


def clock(seconds):
    minutes, secs = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}"


__application__ = [obs]

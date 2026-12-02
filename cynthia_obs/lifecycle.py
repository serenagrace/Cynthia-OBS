"""OBS lifecycle integration."""


async def stop_stream(client):
    manager = getattr(client, "dman", None)
    if manager is not None and "OBSDaemon" in manager.loaded_daemons:
        await manager.request("OBSDaemon", "end_stream", timeout=30)

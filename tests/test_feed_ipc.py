import asyncio
import io
import multiprocessing
import os
import time
from types import SimpleNamespace

import pytest
from cycapture.audio import AudioDaemon
from cynthia.utils.config import Config
from cynthia.utils.ipc import Client, DaemonOperationError, DaemonUnavailable
from cynthia.utils.namespace import Namespace

from cynthia_obs.feed import OBSFeedDaemon


class EmptyRing:
    def wait_frame(self, sequence, timeout):
        time.sleep(timeout)
        return None


def manager_for(manager, path, classes, settings=None, env=None, registry=None):
    return SimpleNamespace(
        context=SimpleNamespace(
            config=Config(settings or {}, registry=registry),
            env=Namespace(env or {}),
            args=Namespace({}),
            drive_path=None,
        ),
        uns=manager.Namespace(),
        namespaces=manager.dict(),
        pending_state={},
        resources={
            "cycapture.video": EmptyRing(),
            "cycapture.native": EmptyRing(),
            "cycapture.audio": EmptyRing(),
        },
        endpoints={
            cls.__name__: str(path / (cls.__name__ + ".sock")) for cls in classes
        },
    )


async def wait_ready(client, name):
    async with asyncio.timeout(5):
        while True:
            try:
                await client.request(name, "ready", timeout=0.5)
                return
            except DaemonUnavailable:
                await asyncio.sleep(0.05)


def stop(daemons):
    for daemon in daemons:
        daemon.ns.run = False
    for daemon in daemons:
        daemon.process.join(7)
        if daemon.process.is_alive():
            daemon.process.kill()
            daemon.process.join(2)
        daemon.close()


def test_obsfeed_invalid_video_config_preserves_state_and_worker(
    monkeypatch, tmp_path, obs_registry
):
    generations = multiprocessing.Value("i", 0)
    start_worker = OBSFeedDaemon._start_worker

    def count_start(daemon):
        with generations.get_lock():
            generations.value += 1
        start_worker(daemon)

    monkeypatch.setattr(OBSFeedDaemon, "_start_worker", count_start)
    with multiprocessing.Manager() as manager:
        initial = {
            "obsfeed": {"enabled": False, "port": 5000, "fps": 30, "height": 720}
        }
        dman = manager_for(
            manager, tmp_path, [OBSFeedDaemon], initial, registry=obs_registry
        )
        dman.uns.obs_fps, dman.uns.obs_height = 30, 720
        daemon = OBSFeedDaemon(dman)

        async def run():
            client = Client(dman.endpoints, backoff=0)
            await wait_ready(client, "OBSFeedDaemon")
            for fps, height in ((999, 480), (24, 999)):
                invalid = {
                    "obsfeed": {
                        "enabled": False,
                        "port": 5001,
                        "fps": fps,
                        "height": height,
                    }
                }
                with pytest.raises(DaemonOperationError):
                    await client.request(
                        "OBSFeedDaemon", "configure", settings=invalid, revision=1
                    )
                assert (dman.uns.obs_fps, dman.uns.obs_height) == (30, 720)
                assert generations.value == 1
                assert getattr(daemon.ns, "config_revision", 0) == 0

            valid = {
                "obsfeed": {"enabled": False, "port": 5000, "fps": 24, "height": 480}
            }
            await client.request(
                "OBSFeedDaemon", "configure", settings=valid, revision=1
            )
            assert (dman.uns.obs_fps, dman.uns.obs_height) == (24, 480)
            assert generations.value == 1

            valid["obsfeed"]["port"] = 5001
            await client.request(
                "OBSFeedDaemon", "configure", settings=valid, revision=2, timeout=8
            )
            assert generations.value == 2
            assert (dman.uns.obs_fps, dman.uns.obs_height) == (24, 480)

        try:
            asyncio.run(run())
        finally:
            stop([daemon])


def test_audio_and_feed_workers_use_fake_sources(monkeypatch, tmp_path, obs_registry):

    class Claim:
        seq = 1
        time_ns = 1_000_000_000

        def release(self):
            pass

    class Source:
        def wait_frame(self, sequence, timeout):
            if not sequence:
                return Claim()
            time.sleep(timeout)
            return None

    with multiprocessing.Manager() as manager:
        dman = manager_for(
            manager,
            tmp_path,
            [AudioDaemon, OBSFeedDaemon],
            {"obsfeed": {"enabled": "always"}},
            registry=obs_registry,
        )
        dman.uns.audio_listeners = 1
        dman.uns.audio_writes = 0
        dman.uns.video_writes = 0
        dman.resources["cycapture.video"] = Source()

        class AudioSink:
            def write(self, data, timestamp):
                if data:
                    dman.uns.audio_writes += 1

        class FakeProcess:
            def __init__(self, *args, **kwargs):
                self.stdout = os.fdopen(os.dup(read_fd), "rb", buffering=0)
                self.stderr = io.BytesIO()
                self.stopped = False

            def poll(self):
                return 0 if self.stopped else None

            def terminate(self):
                self.stopped = True

            def wait(self, timeout=None):
                return 0

        class FakeFeed:
            def __init__(self, *args, **kwargs):
                self.proc = SimpleNamespace(poll=lambda: None)

            def write_claim(self, claim):
                dman.uns.video_writes += 1

            def stop(self):
                pass

        read_fd, write_fd = os.pipe()
        os.write(write_fd, bytes(1920))
        dman.resources["cycapture.audio"] = AudioSink()
        monkeypatch.setattr("cycapture.audio.find_audio_device", lambda env: "fake")
        monkeypatch.setattr("cycapture.audio.subprocess.Popen", FakeProcess)
        monkeypatch.setattr("cynthia_obs.feed.Feed", FakeFeed)
        daemons = [AudioDaemon(dman), OBSFeedDaemon(dman)]

        async def run():
            client = Client(dman.endpoints, backoff=0)
            for daemon in daemons:
                await wait_ready(client, type(daemon).__name__)
            async with asyncio.timeout(5):
                while not (dman.uns.audio_writes and dman.uns.video_writes):
                    await asyncio.sleep(0.05)
            assert (await client.request("AudioDaemon", "status"))["capturing"]
            assert (await client.request("OBSFeedDaemon", "status"))["feeding"]

        try:
            asyncio.run(run())
        finally:
            stop(daemons)
            os.close(read_fd)
            os.close(write_fd)

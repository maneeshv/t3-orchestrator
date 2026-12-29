"""Run with uv run --frozen python tests/dyn.py on macOS."""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from relay import registry


@contextmanager
def isolated():
    t3 = shutil.which("t3")
    if (
        not __debug__
        or subprocess.check_output(
            [t3, "-v"], stderr=subprocess.DEVNULL, timeout=5
        ).strip()
        != b"t3 v0.1.18"
    ):
        raise RuntimeError("Requires T3 0.1.18 and assertions")

    def cli(*args):
        out = subprocess.run(
            [t3, *args, "--base-dir", str(base)],
            cwd=project,
            env=env,
            check=False,
            capture_output=True,
            text=True,
            timeout=35,
        )
        if out.returncode:
            raise RuntimeError(args[:2])
        return out.stdout.strip()

    root = Path(tempfile.mkdtemp(prefix="wake-"))
    base = root / "data"
    project = root / "test"
    project.mkdir()
    state = base / "userdata"
    state.mkdir(parents=True)
    env = {
        "HOME": str(root),
        "TMPDIR": str(root),
        "T3CODE_HOME": str(base),
        "PATH": "/usr/bin:/bin",
        "SHELL": "/bin/sh",
        "LANG": "en_US.UTF-8",
        "DO_NOT_TRACK": "1",
        "T3CODE_NO_TELEMETRY": "1",
    }
    settings = {
        "mcpServers": {
            "orchestration": {
                "enabled": True,
                "transport": {
                    "type": "stdio",
                    "command": sys.executable,
                    "args": [
                        str(Path(__file__).with_name("relay.py").resolve()),
                        str(root),
                    ],
                    "env": [],
                },
            }
        },
        "defaultRuntimeMode": "approval-required",
        "providerInstances": {
            "fixture": {
                "driver": "acpRegistry",
                "enabled": True,
                "displayName": "Fixture",
                "config": {
                    "source": "local",
                    "commandPath": sys.executable,
                    "commandArgs": [
                        str(Path(__file__).with_name("dynamic_acp.py").resolve())
                    ],
                },
            }
        },
    }
    (state / "settings.json").write_text(json.dumps(settings))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    server = subprocess.Popen(
        [
            t3,
            "serve",
            "--base-dir",
            str(base),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--no-browser",
            "--log-level",
            "none",
        ],
        cwd=project,
        env=env,
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError("startup failed")
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise TimeoutError()
        time.sleep(1)
        (root / "fixture.json").write_text(
            json.dumps({"pid": server.pid, "t3": t3, "projects": {}})
        )
        cli("project", "add", ".")
        yield root, cli, project, server.pid
    finally:
        if server.poll() is None:
            os.killpg(server.pid, signal.SIGTERM)
            try:
                server.wait(4)
            except subprocess.TimeoutExpired:
                os.killpg(server.pid, signal.SIGKILL)
                server.wait(2)
        with socket.socket() as check:
            check.settimeout(0.5)
            assert check.connect_ex(("127.0.0.1", port)) != 0
        try:
            os.killpg(server.pid, 0)
        except ProcessLookupError:
            pass
        else:
            raise RuntimeError("server group still present")
        subprocess.run(["trash", str(root)], check=True, timeout=8)
        assert not root.exists()
        print("Teardown verified")


if __name__ == "__main__":

    def stop(*_):
        raise TimeoutError()

    signal.signal(signal.SIGALRM, stop)
    signal.signal(signal.SIGTERM, stop)
    signal.alarm(300)
    with isolated() as (root, cli, project, pid):

        def thread(*args):
            return json.loads(cli("thread", *args, "--json"))

        def start(path, mode="approval-required"):
            # Only the disposable server reads this private fixture.
            settings = root / "data/userdata/settings.json"
            data = json.loads(settings.read_text())
            data["defaultRuntimeMode"] = mode
            settings.write_text(json.dumps(data))
            time.sleep(1)
            t = thread(
                "start",
                str(path),
                "hello",
                "--provider",
                "fixture",
                "--model",
                "default",
                "--wait",
            )
            view = thread("show", t["threadId"])["thread"]
            assert view["runtimeMode"] == mode, (view["runtimeMode"], mode)
            return view

        def call(owner, name, **args):
            res = thread("send", owner, "CALL:" + json.dumps([name, args]), "--wait")
            return json.loads(res["reply"])

        second = root / "second"
        second.mkdir()
        cli("project", "add", str(second))
        a, b = start(project, "auto"), start(second, "full-access")
        standard = start(project)
        private = start(project)
        assert a["projectId"] != b["projectId"]
        config = root / "fixture.json"
        config.write_text(
            json.dumps(
                json.loads(config.read_text())
                | {
                    "projects": {
                        a["projectId"]: str(project),
                        b["projectId"]: str(second),
                    }
                }
            )
        )

        def launch(owner, project):
            return call(
                owner["threadId"],
                "launch_and_subscribe",
                project_id=project["projectId"],
                title="test",
                message="VALUE:51",
                request_id="one",
            )

        x = launch(a, b)
        y = launch(b, a)
        z = launch(standard, b)
        assert all(r.get("state") == "accepted" for r in (x, y, z)), (x, y, z)
        for receipt in (x, y, z):
            worker = thread("show", receipt["worker"])["thread"]
            assert (worker["runtimeMode"], worker["interactionMode"]) == (
                "approval-required",
                "default",
            )
        assert x["worker"] != y["worker"] and launch(a, b) == x
        print("PASS distinct bound owners and cross-project launches", flush=True)

        def native(owner, value):
            receipt = call(
                owner["threadId"],
                "t3_thread_send",
                threadId=x["worker"],
                message="VALUE:" + value,
                mode="queue",
            )
            for _ in range(25):
                view = thread("show", x["worker"])
                if (
                    view["thread"]["status"] == "completed"
                    and view["thread"]["latestRunId"] == receipt["runId"]
                ):
                    break
                time.sleep(0.2)
            inputs = [
                m
                for m in view["messages"]
                if m["role"] == "user" and m["runId"] == receipt["runId"]
            ]
            assert len(inputs) == 1 and inputs[0]["senderThreadId"] == owner["threadId"]

        native(a, "109")
        thread("send", x["worker"], "VALUE:private", "--wait")
        native(b, "foreign")
        native(a, "25")
        reg = registry(root)
        reg.tick()
        reg = registry(root)
        for _ in range(3):
            reg.tick()

        def notices(owner):
            return [
                m["text"].split()[2].rstrip(":")
                for m in thread("show", owner, "--messages", "80")["messages"]
                if m["text"].startswith("T3 notice ")
            ]

        first = a["threadId"]
        other = b["threadId"]
        assert len(notices(standard["threadId"])) == 1
        keys = notices(first)
        assert len(set(keys)) == len(keys) == 3 and len(notices(other)) == 1, keys
        for k, value in zip(keys, ["51", "109", "25"], strict=True):
            lookup = call(first, "get_pending_results", notice_id=k)
            assert lookup["answer"]["untrusted_worker_text"] == value, lookup
        assert call(other, "get_pending_results", notice_id=keys[0]) == {"notice": None}
        print("PASS restart, delayed answers and isolation", flush=True)
        sub = call(first, "list_subscriptions")["subscriptions"][0]
        assert (
            sub["target"]["thread"] == x["worker"] and sub["scope"] == "my_assignments"
        )

        def scope(owner, mode):
            return call(
                owner, "set_subscription_scope", subscription=sub["id"], scope=mode
            )

        assert scope(other, "all_activity") == {"state": "unavailable"}
        assert scope(first, "all_activity")["scope"] == "all_activity"
        thread("send", x["worker"], "VALUE:direct", "--wait")
        native(b, "shared")
        reg = registry(root)
        for _ in range(3):
            reg.tick()
        keys = notices(first)
        assert len(keys) == 5, keys
        for k, value in zip(keys[-2:], ["direct", "shared"], strict=True):
            assert (
                call(first, "get_pending_results", notice_id=k)["answer"][
                    "untrusted_worker_text"
                ]
                == value
            )
        assert scope(first, "my_assignments")["scope"] == "my_assignments"
        assert call(first, "get_pending_results", notice_id=keys[-1]) == {
            "notice": None
        }
        print(
            "PASS owner-only native sends, excluded direct and foreign runs, opt-in and revocation",
            flush=True,
        )
        assert not call(other, "unsubscribe_thread", subscription=sub["id"])[
            "cancelled"
        ]
        assert call(first, "unsubscribe_thread", subscription=sub["id"])["cancelled"]
        assert (
            call(first, "subscribe_thread", worker_thread_id=private["threadId"])[
                "state"
            ]
            == "unavailable"
        )
        thread("send", x["worker"], "VALUE:77", "--wait")
        reg = registry(root)
        reg.tick()
        assert not call(first, "list_subscriptions")["subscriptions"]
        assert notices(first) == keys, (len(notices(first)), len(keys))
        assert thread("show", private["threadId"])["thread"]["runCount"] == 1
        print(
            "PASS opt-out, foreign unsubscribe denial and private control", flush=True
        )

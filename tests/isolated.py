"""Run with uv run --frozen python tests/isolated.py on macOS."""

import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from t3_orchestrator.upstream import T3, Config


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
            timeout=15,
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
                        str(Path(__file__).with_name("fixture.py").resolve())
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
        cli("project", "add", ".")
        import base64
        import hashlib
        import secrets
        import urllib.parse

        def post(path, data, form=False):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request(
                "POST",
                "/oauth/mcp/" + path,
                urllib.parse.urlencode(data) if form else json.dumps(data),
                {
                    "Content-Type": "application/x-www-form-urlencoded"
                    if form
                    else "application/json"
                },
            )
            res = conn.getresponse()
            if res.status >= 300:
                raise RuntimeError(path, res.status)
            return json.loads(res.read())

        redirect = "http://127.0.0.1:9876/callback"
        client = post(
            "register", {"client_name": "proof", "redirect_uris": [redirect]}
        )["client_id"]
        verifier = secrets.token_urlsafe(48)
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        resource = f"http://127.0.0.1:{port}/mcp"
        common = {"client_id": client, "redirect_uri": redirect, "resource": resource}
        pair = json.loads(
            cli(
                "auth",
                "pairing",
                "create",
                "--scope",
                "orchestration:read",
                "--scope",
                "orchestration:operate",
                "--ttl",
                "2m",
                "--json",
            )
        )

        auth = dict(
            **common,
            response_type="code",
            code_challenge=challenge,
            code_challenge_method="S256",
        )
        decision = {
            "_tag": "pairing-code",
            "access": "auto",
            "code": pair["credential"],
        }
        url = post("decision", {"authorization": auth, "decision": decision})[
            "redirectTo"
        ]
        code = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["code"][0]
        token = post(
            "token",
            dict(
                **common,
                grant_type="authorization_code",
                code=code,
                code_verifier=verifier,
            ),
            True,
        )["access_token"]

        initial = json.loads(
            cli(
                "thread",
                "start",
                ".",
                "POC-start",
                "--provider",
                "fixture",
                "--model",
                "default",
                "--wait",
                "--json",
            )
        )
        assert initial["reply"] == "ACK start"
        target = json.loads(cli("thread", "show", initial["threadId"], "--json"))[
            "thread"
        ]
        yield root, resource, token, target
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


@contextmanager
def process(command, env, args):
    proc = subprocess.Popen(
        [str(Path(sys.executable).with_name("t3-orchestrator")), *args, command],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(4)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


@contextmanager
def client(env, args):
    with process("serve", env, args) as p:
        number = 0

        def rpc(method, **params):
            nonlocal number
            number += 1
            packet = {"jsonrpc": "2.0", "method": method, "params": params}
            if not method.startswith("notifications/"):
                packet["id"] = number
            p.stdin.write(json.dumps(packet) + "\n")
            p.stdin.flush()
            if "id" in packet:
                response = json.loads(p.stdout.readline())
                assert response["id"] == number and "error" not in response
                return response["result"]

        rpc(
            "initialize",
            protocolVersion="2025-11-25",
            capabilities={},
            clientInfo={"name": "fixture", "version": "1"},
        )
        rpc("notifications/initialized")
        assert {t["name"] for t in rpc("tools/list")["tools"]} == {
            "subscribe_thread",
            "unsubscribe_thread",
            "watch_project",
            "list_blockers",
            "set_subscription_scope",
            "list_subscriptions",
            "send_and_notify",
            "status",
            "get_pending_results",
        }

        def call(name, **kwargs):
            result = rpc("tools/call", name=name, arguments=kwargs)
            assert not result.get("isError"), name
            return (
                result["structuredContent"]
                if "structuredContent" in result
                else json.loads(result["content"][0]["text"])
            )

        yield call


def until(fn):
    deadline = time.monotonic() + 22
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.2)
    raise TimeoutError("missing expected state")


def exercise():
    with ExitStack() as stack:
        root, url, token, c = stack.enter_context(isolated())
        _, other, bearer, w = stack.enter_context(isolated())
        path = root / "config.toml"
        path.write_text(f'''interval=1
[environments.local]
url="{url}"
token_env="T3_TOKEN_LOCAL"
[environments.other]
url="{other}"
token_env="T3_TOKEN_OTHER"
[coordinator]
environment="local"
project="{c["projectId"]}"
thread="{c["threadId"]}"
[workers.owner]
environment="other"
project="{w["projectId"]}"
thread="{w["threadId"]}"
''')
        path.chmod(0o600)
        config = Config.load(path)
        os.environ.update(T3_TOKEN_LOCAL=token, T3_TOKEN_OTHER=bearer)
        env = {
            "HOME": str(root),
            "PATH": "/usr/bin:/bin",
            "T3_TOKEN_LOCAL": token,
            "T3_TOKEN_OTHER": bearer,
        }
        args = ["--config", str(path), "--state", str(root / "ledger")]
        local = T3(config.environments["local"])
        remote = T3(config.environments["other"])
        coord = config.coordinator
        worker = config.workers["owner"]

        def view():
            return local.read(coord)["thread"]

        def ready(n):
            t = view()
            return t["runCount"] == n and t["status"] == "completed"

        assert ready(1)
        baseline = remote.poll("thread.run_settled", [worker.thread], None)["cursor"]
        with client(env, args) as call:
            assert call("status")["healthy"] is False
            sub = call("watch_project", environment="other", project=w["projectId"])[
                "subscriptions"
            ][0]
            assert (
                call("subscribe_thread", worker="owner", scope="all_activity")[
                    "subscription"
                ]
                == sub
            )
            listed = call("list_subscriptions")["result"][0]
            assert listed["id"] == sub and listed["scope"] == "my_assignments"
            for scope in ("all_activity", "my_assignments"):
                assert (
                    call("set_subscription_scope", subscription=sub, scope=scope)[
                        "scope"
                    ]
                    == scope
                )
                assert call("list_subscriptions")["result"][0]["scope"] == scope
            assert [b["id"] for b in call("list_blockers")["result"]] == ["scan:owner"]

            def send(n):
                return call(
                    "send_and_notify",
                    worker="owner",
                    message=f"POC-{n}",
                    request_id=f"job-{n}",
                )

            first = send(1)
            assert first["state"] == "accepted" and first == send(1)
        until(lambda: remote.read(worker)["thread"]["status"] == "completed")
        local.send(coord, "POC-busy", "hold")
        with process("daemon", env, args):
            with client(env, args) as call:
                until(
                    lambda: any(
                        x["id"] == "coordinator"
                        for x in call("list_blockers")["result"]
                    )
                )
                assert view()["runCount"] == 2
                print("PASS busy deferred", flush=True)
            until(lambda: ready(3))
            assert local.read(coord)["items"][-1]["text"].startswith("ACK")
            print("PASS independent wake after client exit", flush=True)
        with client(env, args) as call:
            second = send(2)
            assert second["state"] == "accepted" and second["run"] != first["run"]
        until(lambda: remote.read(worker)["thread"]["status"] == "completed")
        with process("daemon", env, args):
            until(lambda: ready(4))
        print("PASS restart and second wake", flush=True)
        with client(env, args) as call:
            assert call("unsubscribe_thread", subscription=sub)["cancelled"]
            failure = send("fail")
            assert failure["state"] == "accepted"
        with process("daemon", env, args):
            until(lambda: ready(5))
            with client(env, args) as call:
                items = call("get_pending_results")["recent"]
                assert {i["run"] for i in items} == {
                    r["run"] for r in [first, second, failure]
                }
                assert len(items) == 3 and all(i["state"] == "delivered" for i in items)
                assert items[0]["outcome"] == "failed"
                lookup = call("get_pending_results", notice_id=items[-1]["id"])
                assert (
                    lookup["notice"] == items[-1]
                    and lookup["target"]["thread"] == worker.thread
                )
                assert call("get_pending_results", notice_id="absent") == {
                    "notice": None
                }
                assert call("status")["healthy"]
                assert not call("list_subscriptions")["result"]
                print("PASS failure, exact run IDs, dedup and retirement", flush=True)
        assert ready(5) and remote.read(worker)["thread"]["runCount"] == 4

        def replay():
            return remote.poll("thread.run_settled", [worker.thread], baseline)[
                "events"
            ]

        events = replay()
        assert len(events) == 3 and events == replay()
        assert {e["data"]["runId"] for e in events} == {
            r["run"] for r in [first, second, failure]
        }
        print("PASS real replay", flush=True)
        local.send(coord, "POC-approval", "approval")
        until(lambda: view()["pendingRequestCount"] > 0)
        with client(env, args) as call:
            assert call("subscribe_thread", worker="owner", run_id=first["run"])[
                "subscription"
            ]
            assert call("subscribe_thread", worker="owner", scope="all_activity")[
                "subscription"
            ]
        with process("daemon", env, args):
            with client(env, args) as call:
                until(lambda: len(call("list_subscriptions")["result"]) == 1)
                assert len(call("get_pending_results")["recent"]) == 3
                remote.send(worker, "POC-approval", "worker-approval")
                until(
                    lambda: any(
                        b["id"] == "coordinator"
                        for b in call("list_blockers")["result"]
                    )
                )
                pending = call("get_pending_results")["pending"]
                assert len(pending) == 1 and pending[0]["outcome"] == "needs_input"
                assert remote.read(worker)["thread"]["pendingRequestCount"] == 1
                assert send("defer")["state"] == "deferred"
        assert view()["pendingRequestCount"] == 1 and view()["runCount"] == 6
        print(
            "PASS live permission retained on both, exact replay suppressed, active events",
            flush=True,
        )
        # Direct T3 protocol probe, bypassing our own deferral guard on a scripted thread.
        active = view()["activeRunId"]
        queued = local.send(coord, "POC-queue", "queue-test")
        after = view()
        assert (
            after["activeRunId"] == active
            and after["pendingRequestCount"] == 1
            and queued != active
        )
        assert any(
            r["runId"] == queued and r["status"] == "queued"
            for r in local.read(coord)["recentRuns"]
        )
        print("PASS upstream queue preserved pending approval", flush=True)


if __name__ == "__main__":

    def stop(*_):
        raise TimeoutError("test interrupted")

    signal.signal(signal.SIGALRM, stop)
    signal.signal(signal.SIGTERM, stop)
    signal.alarm(120)
    exercise()

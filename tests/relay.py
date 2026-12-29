"""Isolated relay test adapter. The disposable CLI provides scripted snapshots only."""

import base64
import json
import os
import subprocess
import sys
from pathlib import Path

from t3_orchestrator.dynamic import Registry, relay_owner, serve_scoped
from t3_orchestrator.ledger import Ledger
from t3_orchestrator.service import Service
from t3_orchestrator.upstream import Config


class FixtureClient:
    def __init__(self, root):
        self.root = root
        self.settings = json.loads((root / "fixture.json").read_text())
        assert (
            root.name.startswith("wake-")
            and (root / "data/userdata/settings.json").exists()
        )

    def thread(self, *args):
        env = {
            "HOME": str(self.root),
            "T3CODE_HOME": str(self.root / "data"),
            "TMPDIR": str(self.root),
            "PATH": "/usr/bin:/bin",
            "SHELL": "/bin/sh",
            "LANG": "en_US.UTF-8",
            "DO_NOT_TRACK": "1",
            "T3CODE_NO_TELEMETRY": "1",
        }
        return json.loads(
            subprocess.check_output(
                [
                    self.settings["t3"],
                    "thread",
                    *args,
                    "--json",
                    "--base-dir",
                    str(self.root / "data"),
                ],
                cwd=self.root / "test",
                env=env,
                timeout=15,
                stderr=subprocess.DEVNULL,
            )
        )

    def credential(self):
        # Synthetic access metadata only. Never access the real Keychain.
        data = dict(
            v=1, kind="session", scopes=["orchestration:operate"], rtc="full-access"
        )
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode() + ".fixture"

    def identify(self, thread):
        return self.thread("show", thread)["thread"]

    def launch(self, project, title, message, snapshot, key):
        path = self.settings["projects"][project]
        r = self.thread(
            "start",
            path,
            message,
            "--provider",
            "fixture",
            "--model",
            "default",
            "--wait",
        )
        return dict(
            projectId=project,
            threadId=r["threadId"],
            runId=self.identify(r["threadId"])["latestRunId"],
        )

    def origin(self, thread):
        result = self.thread("show", thread, "--messages", "100")
        items = [
            dict(position=i, type=m["role"] + "_message", **m)
            for i, m in enumerate(result["messages"])
        ]
        runs = [
            dict(ordinal=i + 1, status="completed", runId=m["runId"])
            for i, m in enumerate(x for x in items if x["role"] == "assistant")
        ]
        return dict(thread=result["thread"], recentRuns=runs, items=items)

    def read(self, target):
        return self.origin(target.thread)

    def provenance(self, target, before):
        view = self.read(target)
        for item in view["items"]:
            item.update(
                sourceThreadId=target.thread, visibility="local", status="completed"
            )
        return view | {"hasMore": False}

    def messages(self, target, before):
        return self.read(target)

    def send(self, target, message, key):
        # Only the inert responder is installed, with no permission or question behavior.
        assert self.identify(target.thread)["pendingRequestCount"] == 0
        self.thread("send", target.thread, message, "--wait")
        return self.identify(target.thread)["latestRunId"]

    def poll(self, name, threads, cursor):
        # No outside OAuth in this test. Force reconciliation on every pass.
        return dict(cursor="fixture", events=[], hasMore=False, truncated=True)


def registry(root):
    cfg = Config.model_validate(
        dict(
            environments={
                "local": dict(
                    url="http://127.0.0.1:1/mcp", token_env="T3_TOKEN_MAC_KEYCHAIN"
                )
            },
        )
    )
    service = Service(cfg, Ledger(root / "ledger", cfg))
    service.clients["local"] = FixtureClient(root)
    return Registry(service)


if __name__ == "__main__":
    os.umask(0o077)
    reg = registry(Path(sys.argv[1]))
    serve_scoped(reg, relay_owner(reg.client.settings["pid"]))

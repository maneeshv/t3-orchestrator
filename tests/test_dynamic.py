import os
from types import SimpleNamespace

import pytest

from t3_orchestrator.dynamic import Registry, relay_owner
from t3_orchestrator.ledger import Ledger
from t3_orchestrator.service import Service
from t3_orchestrator.upstream import Config, Unavailable


class Local:
    def __init__(self):
        self.views = {}
        self.sent = []
        self.launches = []
        self.add("a", "one")
        self.add("b", "two")
        self.add("private", "secret")
        self.add("coordinator", "base")
        self.add("fixed", "base")

    def add(self, thread, project):
        self.views[thread] = dict(
            thread=dict(
                threadId=thread,
                projectId=project,
                parentThreadId=None,
                runtimeMode="approval-required",
                interactionMode="default",
                status="completed",
                activeRunId=None,
                runCount=0,
                pendingRequestCount=0,
                archived=False,
                settled=False,
                snoozed=False,
            ),
            recentRuns=[],
            items=[],
        )

    def end(self, thread, text):
        v = self.views[thread]
        n = len(v["recentRuns"]) + 1
        run = f"{thread}-{n}"
        v["thread"]["runCount"] = n
        v["recentRuns"].append(dict(ordinal=n, status="completed", runId=run))
        v["items"].append(
            dict(
                type="assistant_message",
                position=n,
                runId=run,
                text=text,
                createdBy="agent",
                creationSource="provider",
            )
        )
        return run

    def launch(self, project, title, message, snapshot, key):
        worker = f"worker-{len(self.launches)}"
        self.launches.append(key)
        self.add(worker, project)
        return dict(threadId=worker, projectId=project, runId=self.end(worker, message))

    def identify(self, thread):
        return self.views[thread]["thread"]

    def read(self, target):
        return self.views[target.thread]

    def origin(self, thread):
        return self.views[thread]

    def messages(self, target, before):
        return self.read(target)

    def send(self, target, message, key):
        self.sent.append((target.thread, message))
        return self.end(target.thread, "ack")

    def poll(self, name, threads, cursor):
        assert "private" not in threads
        return dict(cursor="next", events=[], truncated=True, hasMore=False)


@pytest.fixture
def setup(tmp_path):
    cfg = Config.model_validate(
        {
            "environments": {
                "local": {
                    "url": "http://127.0.0.1:9000/mcp",
                    "token_env": "T3_TOKEN_MAC_KEYCHAIN",
                }
            },
            "coordinator": {
                "thread": "coordinator",
                "environment": "local",
                "project": "base",
            },
            "workers": {
                "fixed": {"thread": "fixed", "environment": "local", "project": "base"}
            },
        }
    )
    client = Local()

    def restart():
        config = cfg.model_copy(deep=True)
        svc = Service(config, Ledger(tmp_path / "state", config))
        svc.clients = {"local": client}
        return Registry(svc)

    return client, restart


def launch(reg, who):
    t = reg.client.identify(who)
    t.update(status="running", activeRunId="calling")
    try:
        return reg.invoke(who, "launch", "third", "Job", "51", "same-id")
    finally:
        t.update(status="completed", activeRunId=None)


def test_isolated_owners_and_restart(setup):
    c, restart = setup
    reg = restart()
    a = launch(reg, "a")
    b = launch(reg, "b")
    assert a == launch(reg, "a") and len(set(c.launches)) == 2
    assert a["worker"] != b["worker"]
    for answer in ["109", "25"]:
        c.end(a["worker"], answer)
    c.identify("a").update(status="running")
    reg.tick()
    assert [p[0] for p in c.sent] == ["b"]
    c.identify("a").update(status="completed")
    reg = restart()
    for _ in range(4):
        reg.tick()
    assert [p[0] for p in c.sent] == ["b", "a", "a", "a"]
    for (_, message), value in zip(c.sent[1:], ["51", "109", "25"], strict=True):
        key = message.split()[2].rstrip(":")
        assert (
            reg.invoke("a", "lookup", key)["answer"]["untrusted_worker_text"] == value
        )
        assert reg.invoke("b", "lookup", key) == {"notice": None}
    sub = reg.invoke("a", "list")["subscriptions"][0]
    assert not reg.invoke("b", "unsubscribe", sub["id"])["cancelled"]
    assert reg.invoke("a", "unsubscribe", sub["id"])["cancelled"]
    c.end(a["worker"], "no")
    reg = restart()
    reg.tick()
    assert len(c.sent) == 4 and not reg.invoke("a", "list")["subscriptions"]
    assert launch(reg, "a") == a
    assert not reg.invoke("a", "list")["subscriptions"]


def test_private_and_cycles(setup):
    c, restart = setup
    reg = restart()
    assert reg.invoke("a", "watch", "private") == {"state": "unavailable"}
    a, _ = reg.identify("a")
    b, _ = reg.identify("b")
    reg.watch(a, "b", operator=True)
    with pytest.raises(Unavailable):
        reg.watch(b, "a", operator=True)
    with pytest.raises(Unavailable):
        reg.watch(b, "b", operator=True)
    with pytest.raises(Unavailable):
        reg.watch(a, "fixed", operator=True)
    c.end("private", "history")
    reg.watch(a, "private", operator=True)
    assert reg.routes(a)[-1]["floor"] == 1


def test_uncertain_launch(setup):
    c, restart = setup

    def uncertain(*args):
        c.launches.append("one")
        raise TimeoutError()

    c.launch = uncertain
    assert launch(restart(), "a")["state"] == "unknown"
    assert launch(restart(), "a")["state"] == "unknown"
    assert len(c.launches) == 1


@pytest.mark.parametrize(
    "change",
    [
        dict(relationshipToParent="subagent", parentThreadId="a"),
        dict(readOnly=True),
        dict(runtimeMode="full-access"),
        dict(interactionMode="plan"),
        dict(movedTo={"threadId": "b"}),
    ],
)
def test_scope(setup, change):
    c, restart = setup
    c.identify("a").update(change)
    assert launch(restart(), "a") == {"state": "unavailable"}
    assert not c.launches


def test_fork_owns_its_launch(setup):
    c, restart = setup
    c.identify("a").update(relationshipToParent="fork", parentThreadId="b")
    reg = restart()
    assert launch(reg, "a")["state"] == "accepted"
    reg.tick()
    assert c.sent[0][0] == "a" and not reg.invoke("b", "list")["subscriptions"]


def test_spoof(monkeypatch):
    monkeypatch.setenv("T3CODE_MCP_SERVER", "1")
    monkeypatch.setenv("T3CODE_THREAD_ID", "a")
    with pytest.raises(Unavailable):
        relay_owner(os.getppid() + 1)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", lambda fd: SimpleNamespace(st_mode=0))
        with pytest.raises(Unavailable):
            relay_owner(os.getppid())


def test_no_probe_of_private_thread(setup, monkeypatch):
    c, restart = setup
    reg = restart()
    original = c.identify

    def safe(thread):
        assert thread == "a"
        return original(thread)

    monkeypatch.setattr(c, "identify", safe)
    owner, _ = reg.identify("a")
    with pytest.raises(Unavailable):
        reg.watch(owner, "private")


def test_no_launch_when_inactive(setup):
    c, restart = setup
    assert restart().invoke("a", "launch", "third", "Job", "51", "new") == {
        "state": "unavailable"
    }
    assert not c.launches


def test_scoped_resume_after_optout(setup):
    c, restart = setup
    reg = restart()
    worker = launch(reg, "a")["worker"]
    sub = reg.invoke("a", "list")["subscriptions"][0]
    reg.invoke("a", "unsubscribe", sub["id"])
    c.end(worker, "ignored")
    assert reg.invoke("b", "watch", worker) == {"state": "unavailable"}
    assert reg.invoke("a", "watch", worker)["state"] == "subscribed"
    reg.tick()
    assert not c.sent
    c.end(worker, "current")
    reg.tick()
    assert len(c.sent) == 1


def test_wire_launch_scope(monkeypatch):
    from t3_orchestrator.upstream import T3

    client = T3(None)

    def capture(method, name, args):
        assert (method, name) == ("tools/call", "t3_thread_launch")
        assert args == {
            "projectId": "project",
            "clientRequestId": "id",
            "message": "msg",
            "title": "title",
            "runtimeMode": "approval-required",
            "interactionMode": "default",
            "modelSelection": {"instanceId": "fixture", "model": "default"},
        }

    monkeypatch.setattr(client, "rpc", capture)
    client.launch(
        "project",
        "title",
        "msg",
        {"providerInstanceId": "fixture", "model": "default"},
        "id",
    )


def test_read_only_lookup_after_restart(setup, monkeypatch):
    c, restart = setup
    reg = restart()
    launch(reg, "a")
    reg.tick()
    key = c.sent[0][1].split()[2].rstrip(":")
    reg = restart()
    monkeypatch.setattr(reg, "sync", lambda *_: pytest.fail("unexpected sync"))
    monkeypatch.setattr(
        reg, "service", lambda *_: pytest.fail("unexpected ledger initialization")
    )
    before = reg.s.db.total_changes
    assert reg.invoke("a", "lookup", key)["answer"]["untrusted_worker_text"] == "51"
    assert reg.invoke("b", "lookup", key) == {"notice": None}
    assert reg.s.db.total_changes == before
    sub = restart().invoke("a", "list")["subscriptions"][0]
    assert restart().invoke("a", "unsubscribe", sub["id"])["cancelled"]
    assert reg.invoke("a", "lookup", key) == {"notice": None}


def test_scoped_catalog_marks_only_lookup_read_only(monkeypatch):
    import asyncio
    import logging

    from mcp.server.fastmcp import FastMCP

    from t3_orchestrator.dynamic import serve_scoped

    tools = {}

    def capture(server, transport):
        tools.update({t.name: t.annotations for t in asyncio.run(server.list_tools())})

    monkeypatch.setattr(FastMCP, "run", capture)
    monkeypatch.setattr(logging, "disable", lambda *_: None)
    serve_scoped(None, "fixture")
    assert tools["get_pending_results"].readOnlyHint is True
    assert tools["launch_and_subscribe"] is None
    assert [k for k, v in tools.items() if v] == ["get_pending_results"]

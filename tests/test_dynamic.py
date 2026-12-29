import base64
import json
import os
from types import SimpleNamespace

import pytest

from t3_orchestrator.dynamic import Registry, relay_owner
from t3_orchestrator.ledger import Ledger
from t3_orchestrator.service import Service
from t3_orchestrator.upstream import Config, Unavailable


class Local:
    ceiling = "full-access"

    def credential(self):
        data = dict(
            v=1, kind="session", scopes=["orchestration:operate"], rtc=self.ceiling
        )
        return (
            base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
            + ".fixture"
        )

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

    def end(self, thread, text, sender=None):
        v = self.views[thread]
        n = len(v["recentRuns"]) + 1
        run = f"{thread}-{n}"
        v["thread"]["runCount"] = n
        v["recentRuns"].append(dict(ordinal=n, status="completed", runId=run))
        v["items"].append(
            dict(
                type="user_message",
                position=2 * n - 1,
                runId=run,
                createdBy="agent",
                creationSource="mcp",
                visibility="local",
                sourceThreadId=thread,
                status="completed",
                senderThreadId=sender,
            )
        )
        v["items"].append(
            dict(
                type="assistant_message",
                position=2 * n,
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

    def provenance(self, target, before):
        return self.read(target) | {"hasMore": False}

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
        c.end(a["worker"], answer, "a")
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
        dict(runtimeMode="auto-accept-edits"),
        dict(runtimeMode=None),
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
    c.end(worker, "current", "a")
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


def login_cycle(reg):
    # login_tick schedules the root service after the dynamic owners.
    reg.tick()
    reg.base.tick()


@pytest.mark.parametrize("mode", ["approval-required", "auto", "full-access"])
@pytest.mark.parametrize("owner", ["coordinator", "a"])
def test_coordinator_modes(setup, mode, owner):
    c, restart = setup
    c.identify(owner).update(runtimeMode=mode)
    reg = restart()
    worker = launch(reg, owner)["worker"]
    assert c.identify(worker)["runtimeMode"] == "approval-required"
    c.identify(owner).update(pendingRequestCount=1)
    login_cycle(reg)
    assert not c.sent
    c.identify(owner).update(pendingRequestCount=0, interactionMode="plan")
    login_cycle(restart())
    assert not c.sent
    c.identify(owner).update(interactionMode="default")
    login_cycle(restart())
    assert [who for who, _ in c.sent] == [owner]
    key = c.sent[0][1].split()[2].rstrip(":")
    assert (
        restart().invoke(owner, "lookup", key)["answer"]["untrusted_worker_text"]
        == "51"
    )
    c.identify(worker).update(runtimeMode="full-access")
    assert restart().invoke(owner, "lookup", key)["answer"] == {"state": "unavailable"}
    c.end(worker, "private")
    login_cycle(restart())
    assert len(c.sent) == 1


@pytest.mark.parametrize("owner", ["coordinator", "a"])
@pytest.mark.parametrize(
    "mode,ceiling",
    [
        ("auto", "approval-required"),
        ("auto", "auto-accept-edits"),
        ("full-access", "auto"),
        ("full-access", None),
    ],
)
def test_limited_oauth_defers_before_write(setup, owner, mode, ceiling):
    c, restart = setup
    c.ceiling = ceiling
    c.identify(owner).update(runtimeMode=mode)
    reg = restart()
    launch(reg, owner)
    login_cycle(reg)
    reg = restart()
    login_cycle(reg)
    assert not c.sent
    assert reg.s.rows("SELECT 1 FROM blockers WHERE reason LIKE 'OAuth%'")
    service = reg.service(reg.identify(owner)[0])
    assert service.store.rows("SELECT state FROM results") == [{"state": "pending"}]
    c.ceiling = mode
    login_cycle(restart())
    login_cycle(restart())
    assert len(c.sent) == 1


def test_oauth_metadata_fails_closed():
    from t3_orchestrator.upstream import wake_ceiling

    for raw in ("", "broken", "!.fixture", "W10.fixture", None):
        assert wake_ceiling(raw) is None
    claims = dict(v=1, kind="session", scopes=["orchestration:read"], rtc="full-access")
    assert (
        wake_ceiling(
            base64.urlsafe_b64encode(json.dumps(claims).encode()).decode() + ".fixture"
        )
        is None
    )


def test_unknown_after_wire_denial_not_retried(setup):
    c, restart = setup
    c.identify("a").update(runtimeMode="auto")
    reg = restart()
    launch(reg, "a")

    def denied(*args):
        c.sent.append("attempt")
        raise Unavailable()

    c.send = denied
    login_cycle(reg)
    reg = restart()
    login_cycle(reg)
    assert c.sent == ["attempt"]
    assert reg.services["a"].store.rows("SELECT state FROM results") == [
        {"state": "unknown"}
    ]


def test_wrong_launch_mode_never_registered(setup):
    c, restart = setup
    original = c.launch

    def wrong_mode(*args):
        result = original(*args)
        c.identify(result["threadId"]).update(runtimeMode="auto")
        return result

    c.launch = wrong_mode
    reg = restart()
    assert launch(reg, "a")["state"] == "unknown"
    assert launch(restart(), "a")["state"] == "unknown"
    assert not reg.s.rows("SELECT * FROM routes") and len(c.launches) == 1


def test_scoped_bootstrap_without_fixed_threads(tmp_path, monkeypatch):
    from t3_orchestrator import macos

    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)
    runtime = tmp_path / ".t3/userdata/server-runtime.json"
    runtime.parent.mkdir(parents=True)
    runtime.write_text(json.dumps({"port": 43100}))
    checked = []
    monkeypatch.setattr(macos, "verify_server", checked.append)
    path = tmp_path / "config.toml"
    macos.write_scoped_config(path)
    assert checked == ["http://127.0.0.1:43100/mcp"]
    with pytest.raises(FileExistsError):
        macos.write_scoped_config(path)
    c = Local()

    def start():
        config = Config.load(path)
        assert config.coordinator is None and config.workers == {}
        service = Service(config, Ledger(tmp_path / "state", config))
        service.clients = {"local": c}
        reg = Registry(service)
        macos.login_tick(service, reg)
        return reg

    reg = start()
    assert not c.sent and reg.s.status(5)["healthy"]
    launch(reg, "a")
    reg = start()
    assert [owner for owner, _ in c.sent] == ["a"]
    key = c.sent[0][1].split()[2].rstrip(":")
    assert reg.invoke("a", "lookup", key)["answer"]["untrusted_worker_text"] == "51"
    assert reg.invoke("b", "lookup", key) == {"notice": None}
    a, _ = reg.identify("a")
    b, _ = reg.identify("b")
    reg.watch(a, "b", operator=True)
    with pytest.raises(Unavailable):
        reg.watch(b, "a", operator=True)


def test_manual_config_still_requires_fixed_routes():
    env = {
        "local": {"url": "http://127.0.0.1:43100/mcp", "token_env": "T3_TOKEN_FIXTURE"}
    }
    with pytest.raises(ValueError):
        Config(environments=env)
    with pytest.raises(ValueError):
        Config(
            environments=env,
            coordinator={"environment": "local", "project": "p", "thread": "a"},
        )
    env["local"]["token_env"] = "T3_TOKEN_MAC_KEYCHAIN"
    with pytest.raises(ValueError):
        Config(
            environments=env,
            workers={"w": {"environment": "local", "project": "p", "thread": "b"}},
        )


def notice_keys(c):
    return [message.split()[2].rstrip(":") for _, message in c.sent]


def test_interleaved_activity_and_scope_boundary(setup):
    c, restart = setup
    reg = restart()
    receipt = launch(reg, "a")
    w = receipt["worker"]
    sub = reg.invoke("a", "list")["subscriptions"][0]
    assert sub["scope"] == "my_assignments"
    c.end(w, "human")
    c.views[w]["items"][-2].update(createdBy="user", creationSource="desktop")
    c.end(w, "external")
    c.end(w, "third", "b")
    c.end(w, "owner", "a")
    for _ in range(3):
        restart().tick()
    keys = notice_keys(c)
    assert [
        reg.invoke("a", "lookup", k)["answer"]["untrusted_worker_text"] for k in keys
    ] == ["51", "owner"]
    assert reg.invoke("b", "scope", sub["id"], "all_activity") == {
        "state": "unavailable"
    }
    assert reg.invoke("a", "scope", sub["id"], "invalid") == {"state": "unavailable"}
    assert (
        reg.invoke("a", "scope", sub["id"], "all_activity")["scope"] == "all_activity"
    )
    assert launch(restart(), "a") == receipt
    c.end(w, "shared", "b")
    # Duplicate mode requests do not reset the floor or consume waiting work.
    assert (
        restart().invoke("a", "scope", sub["id"], "all_activity")["scope"]
        == "all_activity"
    )
    restart().tick()
    assert len(c.sent) == 3
    key = notice_keys(c)[-1]
    assert (
        restart().invoke("a", "lookup", key)["answer"]["untrusted_worker_text"]
        == "shared"
    )
    c.identify("a").update(status="running")
    c.end(w, "busy")
    reg = restart()
    reg.tick()
    old = reg.services["a"].store.pending()[0]["id"]
    assert (
        reg.invoke("a", "scope", sub["id"], "my_assignments")["scope"]
        == "my_assignments"
    )
    c.identify("a").update(status="completed")
    for k in (old, key):
        assert restart().invoke("a", "lookup", k) == {"notice": None}
    restart().tick()
    assert len(c.sent) == 3
    assert (
        reg.invoke("a", "scope", sub["id"], "all_activity")["scope"] == "all_activity"
    )
    restart().tick()
    assert len(c.sent) == 3 and reg.invoke("a", "lookup", key) == {"notice": None}
    assert reg.invoke("a", "unsubscribe", sub["id"])["cancelled"]
    assert launch(reg, "a") == receipt and not reg.invoke("a", "list")["subscriptions"]


@pytest.mark.parametrize(
    "outcome",
    ["failed", "cancelled", "interrupted", "rolled_back", "needs_input", "closed"],
)
@pytest.mark.parametrize(
    "mode,sender,expected",
    [
        ("my_assignments", "a", True),
        ("my_assignments", "b", False),
        ("my_assignments", None, False),
        ("all_activity", None, True),
    ],
)
def test_scope_on_every_outcome(setup, outcome, mode, sender, expected):
    c, restart = setup
    reg = restart()
    worker = launch(reg, "a")["worker"]
    reg.tick()
    sub = reg.invoke("a", "list")["subscriptions"][0]
    reg.invoke("a", "scope", sub["id"], mode)
    rid = c.end(worker, "data", sender)
    v = c.views[worker]
    v["recentRuns"][-1]["status"] = (
        outcome if outcome not in ("needs_input", "closed") else "running"
    )
    if outcome == "needs_input":
        v["thread"].update(activeRunId=rid, pendingRequestCount=1)
    if outcome == "closed":
        v["thread"].update(archived=True, latestRunId=rid)
    reg = restart()
    reg.tick()
    assert len(c.sent) == 1 + int(expected)
    if expected:
        assert outcome in c.sent[-1][1]
    else:
        assert not reg.services["a"].store.rows(
            "SELECT 1 FROM results WHERE run=?", rid
        )
        assert not reg.services["a"].store.rows(
            "SELECT 1 FROM blockers WHERE id LIKE 'input:%' OR id LIKE 'closed:%'"
        )


@pytest.mark.parametrize(
    "change",
    [
        {"createdBy": "user"},
        {"creationSource": "provider"},
        {"senderThreadId": "b"},
        {"sourceThreadId": "other"},
        {"visibility": "inherited"},
        {"status": "failed"},
        {"runId": "other"},
    ],
)
def test_receipt_cannot_override_conflicting_sender(setup, change):
    c, restart = setup
    reg = restart()
    w = launch(reg, "a")["worker"]
    c.views[w]["items"][0].update(change)
    reg.tick()
    assert not c.sent


def test_mixed_run_revokes_pending_and_delivered_lookup(setup):
    c, restart = setup
    reg = restart()
    w = launch(reg, "a")["worker"]
    reg.tick()
    key = notice_keys(c)[0]
    v = c.views[w]
    v["items"].append(dict(v["items"][0], position=3, senderThreadId="b"))
    assert reg.invoke("a", "lookup", key) == {"notice": None}
    v["items"].pop()
    c.identify("a").update(status="running")
    c.end(w, "data", "a")
    reg.tick()
    pending = reg.services["a"].store.pending()[0]
    v["items"].append(dict(v["items"][-2], position=5, createdBy="user"))
    c.identify("a").update(status="completed")
    restart().tick()
    assert len(c.sent) == 1 and reg.invoke("a", "lookup", pending["id"]) == {
        "notice": None
    }


def test_default_migration_hides_historical_unattributed_runs(setup):
    c, restart = setup
    reg = restart()
    w = launch(reg, "a")["worker"]
    reg.tick()
    svc = reg.services["a"]
    sub = svc.store.subscriptions()[0]
    # Reconstruct the previous six-column schema and its broad interests.
    with svc.store.db:
        svc.store.sql("UPDATE subscriptions SET scope='all_activity'")
    c.end(w, "secret", "b")
    reg.tick()
    c.identify("a").update(status="running")
    c.end(w, "secret2")
    reg.tick()
    old = svc.store.pending()[0]["id"]
    keys = notice_keys(c)
    with svc.store.db:
        svc.store.sql("ALTER TABLE subscriptions DROP COLUMN scope")
    c.identify("a").update(status="completed")
    reg = restart()
    reg.tick()
    current = reg.invoke("a", "list")["subscriptions"][0]
    assert current["id"] == sub["id"] and current["scope"] == "my_assignments"
    assert notice_keys(c) == keys and len(keys) == 2
    for k in (old, keys[-1]):
        assert reg.invoke("a", "lookup", k) == {"notice": None}
    assert reg.invoke("a", "lookup", keys[0])["answer"]["untrusted_worker_text"] == "51"
    assert [r["id"] for r in reg.services["a"].result_view()["recent"]] == keys[:1]
    assert not reg.services["a"].store.pending()


def test_mixed_across_pages_and_incomplete_history(setup):
    c, restart = setup
    reg = restart()
    worker = launch(reg, "a")["worker"]
    view = c.views[worker]

    def page(target, before):
        if before is None:
            return view | {"hasMore": True, "earlierPosition": 1}
        assert before == 1
        return view | {
            "items": [dict(view["items"][0], position=0, createdBy="user")],
            "hasMore": False,
        }

    c.provenance = page
    reg.tick()
    assert not c.sent
    c.provenance = lambda target, before: view | {"hasMore": True, "earlierPosition": 1}
    reg.tick()
    assert not c.sent and reg.services["a"].store.rows(
        "SELECT 1 FROM blockers WHERE id LIKE 'read:%'"
    )

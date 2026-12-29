import json

import pytest

from t3_orchestrator.cli import operation, resolve
from t3_orchestrator.ledger import Ledger, lock
from t3_orchestrator.service import Service, idle
from t3_orchestrator.upstream import Config, Endpoint, Unavailable


class Fake:
    def __init__(self):
        self.runs = []
        self.overrides = {}
        self.calls = []
        self.truncated = False
        self.offline = False
        self.uncertain = False
        self.events = []

    def read(self, target):
        t = dict(
            threadId=target.thread,
            projectId=target.project,
            parentThreadId=None,
            activeRunId=None,
            runCount=len(self.runs),
            pendingRequestCount=0,
            archived=False,
            settled=False,
            snoozed=False,
            status="completed",
        )
        return {"thread": t | self.overrides, "recentRuns": self.runs[-50:]}

    def provenance(self, target, before):
        return self.read(target) | {"items": [], "hasMore": False}

    def poll(self, name, threads, cursor):
        if self.offline:
            raise Unavailable()
        return dict(
            cursor="next", events=self.events, hasMore=False, truncated=self.truncated
        )

    def send(self, target, message, key):
        self.calls.append((target.thread, message, key))
        if self.uncertain:
            raise TimeoutError()
        return "run" + str(len(self.calls))

    def end(self, status="completed"):
        n = len(self.runs) + 1
        self.runs.append(dict(runId=f"run{n}", status=status, ordinal=n))


@pytest.fixture
def service(tmp_path):
    config = Config.model_validate(
        dict(
            environments={
                "local": dict(url="http://127.0.0.1:1234/mcp", token_env="T3_TOKEN_A"),
                "other": dict(url="https://example.org/mcp", token_env="T3_TOKEN_B"),
            },
            coordinator=dict(environment="local", project="p", thread="coordinator"),
            workers={"owner": dict(environment="other", project="q", thread="worker")},
        )
    )
    s = Service(config, Ledger(tmp_path / "state", config))
    s.clients = {"local": Fake(), "other": Fake()}
    return s


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost/mcp",
        "http://example.com/mcp",
        "https://name@example.org/mcp",
        "https://example.org/mcp?q=a",
        "file:///mcp",
        "https://example.org/path",
    ],
)
def test_unsafe_endpoint(url):
    with pytest.raises(ValueError):
        Endpoint(url=url, token_env="T3_TOKEN_A")


@pytest.mark.parametrize(
    "change",
    [
        {"activeRunId": "r"},
        {"pendingRequestCount": 1},
        {"pendingQuestionRequestIds": ["q"]},
        {"status": "running"},
        {"status": "waiting"},
        {"status": "failed"},
        {"settled": True},
        {"archived": True},
        {"snoozed": True},
        {"pendingBackgroundTasks": [1]},
    ],
)
def test_defer(service, change):
    c, w = service.clients.values()
    w.overrides = change
    assert service.assign("owner", "hello", "one")["state"] == "deferred"
    assert not w.calls
    w.overrides = {}
    service.subscribe("owner", scope="all_activity")
    c.overrides = change
    w.end()
    service.tick()
    assert not c.calls and len(service.store.pending()) == 1
    c.overrides = {}
    service.tick()
    assert len(c.calls) == 1


def test_missing_state():
    with pytest.raises(KeyError):
        idle({"status": "completed"})


@pytest.mark.parametrize(
    "change",
    [
        {"projectId": "other"},
        {"threadId": "coordinator"},
        {"movedTo": {"threadId": "elsewhere"}},
        {"parentThreadId": "child"},
        {"readOnly": True},
    ],
)
def test_scope(service, change):
    c, w = service.clients.values()
    w.overrides = change
    with pytest.raises(Unavailable):
        service.assign("owner", "hello", "one")
    assert not w.calls and not c.calls


def test_binding(service):
    config = service.config.model_dump()
    config["workers"]["owner"]["thread"] = "coordinator"
    with pytest.raises(ValueError):
        Config.model_validate(config)
    config["workers"]["owner"]["thread"] = "new"
    with pytest.raises(ValueError):
        Ledger(service.store.path, Config.model_validate(config))


def test_unknown_assignment(service):
    c, w = service.clients.values()
    w.uncertain = True
    assert service.assign("owner", "message", "one")["state"] == "unknown"
    assert service.assign("owner", "message", "one")["state"] == "unknown"
    assert len(w.calls) == 1
    with pytest.raises(ValueError):
        service.assign("owner", "changed", "one")
    w.end()
    resolve(service, "assignments:one", "run1")
    service.tick()
    # Manual confirmation is not an upstream sender receipt.
    assert not c.calls
    assert "message" not in json.dumps(service.store.dashboard(5))


def test_unknown_notice(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.end()
    c.uncertain = True
    service.tick()
    service.tick()
    row = service.store.pending()[0]
    assert len(c.calls) == 1 and row["state"] == "unknown"
    resolve(service, "results:" + row["id"], None)
    assert not service.store.pending()


def test_crash_and_lock(service):
    s = service.store
    with s.db:
        s.sql("INSERT INTO assignments VALUES('one','owner','digest','sending',NULL)")
    with operation(service):
        assert service.receipt("one")["state"] == "unknown"
        with pytest.raises(BlockingIOError), operation(service):
            pass
    with (
        lock(s.path / "daemon.lock"),
        pytest.raises(BlockingIOError),
        lock(s.path / "daemon.lock"),
    ):
        pass


def test_retention_and_disconnect(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.offline = True
    service.tick()
    assert not service.store.status(1)["healthy"]
    w.offline = False
    w.truncated = True
    for _ in range(55):
        w.end()
    service.tick()
    assert len(service.store.pending()) == 49
    keys = [b["id"] for b in service.store.status(1)["blockers"]]
    assert any(k.startswith("history:") for k in keys)
    assert any(k.startswith("gap:") for k in keys)


def test_exact_and_cancel(service):
    c, w = service.clients.values()
    w.end()
    sub = service.subscribe("owner", scope="all_activity")
    exact = service.subscribe("owner", "run1", "all_activity")
    assert service.project("other", "q") == [sub]
    with pytest.raises(ValueError):
        service.project("local", "q")
    with pytest.raises(ValueError):
        service.subscribe("owner", "run2")
    c.overrides = {"status": "running"}
    w.end("failed")
    service.tick()
    assert len(service.store.pending()) == 2
    service.unsubscribe(exact)
    assert [r["outcome"] for r in service.store.pending()] == ["failed"]
    service.unsubscribe(sub)
    assert not service.store.pending()


def test_input_and_resolution(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.overrides = {"activeRunId": "run1", "pendingRequestCount": 1}
    service.tick()
    assert "needs_input" in c.calls[0][1]
    w.overrides = {}
    w.end("interrupted")
    service.last_scan.clear()
    service.tick()
    assert "interrupted" in c.calls[1][1]
    assert service.store.status(1)["healthy"]


def test_replay(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    service.tick()
    w.end("cancelled")
    name = "thread.run_settled"
    w.events = [
        dict(
            name=name,
            data=dict(
                type=name,
                threadId="worker",
                projectId="q",
                parentThreadId=None,
                isSubagentChild=False,
            ),
        )
    ]
    service.tick()
    service.tick()
    assert len(c.calls) == 1 and "cancelled" in c.calls[0][1]


def test_closed(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.overrides = {"archived": True}
    service.tick()
    assert "closed" in c.calls[0][1]


def test_permission_episodes(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    for value in [1, 1, 0, 1]:
        w.overrides = {"pendingRequestCount": value, "activeRunId": "run1"}
        service.last_scan.clear()
        service.tick()
    assert len(c.calls) == 2


def test_cancelled_interest_does_not_drop_overlapping_watch(service):
    c, w = service.clients.values()
    sub = service.subscribe("owner", scope="all_activity")
    w.end()
    service.subscribe("owner", "run1", "all_activity")
    c.overrides = {"status": "waiting"}
    service.tick()
    service.unsubscribe(sub)
    assert len(service.store.pending()) == 1
    c.overrides = {}
    service.tick()
    assert len(c.calls) == 1


def test_durable_scan_on_new_exact_watch(service):
    c, w = service.clients.values()
    w.end()
    service.subscribe("owner", scope="all_activity")
    service.tick()
    another = Service(service.config, Ledger(service.store.path, service.config))
    another.clients = service.clients
    another.subscribe("owner", "run1", "all_activity")
    service.tick()
    assert len(c.calls) == 1


def test_moved_source_is_quarantined(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.end()
    c.overrides = {"status": "running"}
    service.tick()
    c.overrides = {}
    w.overrides = {"projectId": "moved"}
    service.tick()
    assert not c.calls and service.store.pending()
    assert any(b["id"] == "source:owner" for b in service.store.status(5)["blockers"])


def test_queue_only_and_ambiguous_reply(service, monkeypatch):
    from t3_orchestrator.upstream import T3

    target = service.config.coordinator
    client = T3(service.config.environments["local"])

    def rpc(method, name, args):
        assert (method, name) == ("tools/call", "t3_thread_send")
        assert args["mode"] == "queue" and args["clientRequestId"] == "stable"
        return {"threadId": target.thread, "delivery": "steered", "runId": "run1"}

    monkeypatch.setattr(client, "rpc", rpc)
    with pytest.raises(Unavailable):
        client.send(target, "notice", "stable")


def test_crash_at_external_boundary(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.end()

    def crash(*args):
        raise SystemExit()

    c.send = crash
    with pytest.raises(SystemExit):
        service.tick()
    restarted = Service(service.config, Ledger(service.store.path, service.config))
    restarted.clients = service.clients
    with operation(restarted):
        restarted.tick()
    assert restarted.store.pending()[0]["state"] == "unknown"


def test_delivered_notice_lookup_beyond_window(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    for _ in range(51):
        w.end()
        service.last_scan.clear()
        service.tick()
    notice = c.calls[0][1].split()[2].removesuffix(":")
    reopened = Ledger(service.store.path, service.config)
    assert notice not in {r["id"] for r in reopened.dashboard(1)["recent"]}
    assert not reopened.pending()
    assert reopened.notice(notice)["run"] == "run1"
    assert reopened.notice("absent") is None


@pytest.mark.parametrize("scan_before_delivery", [True, False])
def test_superseded_question(service, scan_before_delivery):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    c.overrides = {"status": "running"}
    w.overrides = {
        "activeRunId": "r",
        "pendingRequestCount": 1,
        "pendingQuestionRequestIds": ["A"],
    }
    service.tick()
    old = service.store.pending()[0]["id"]
    w.overrides["pendingQuestionRequestIds"] = ["B"]
    if scan_before_delivery:
        service.last_scan.clear()
        service.tick()
    c.overrides = {}
    service.tick()
    service.tick()
    service.tick()
    assert len(c.calls) == 1 and old not in c.calls[0][1]
    assert service.store.notice(old)["state"] == "resolved"


@pytest.mark.parametrize("flag", ["archived", "settled"])
def test_reopened_before_delivery(service, flag):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    c.overrides = {"status": "running"}
    w.overrides = {flag: True, "latestRunId": "r"}
    service.tick()
    old = service.store.pending()[0]["id"]
    w.overrides[flag] = False
    c.overrides = {}
    service.tick()
    assert not c.calls and not service.store.pending()
    assert service.store.notice(old)["state"] == "resolved"
    w.overrides[flag] = True
    service.last_scan.clear()
    service.tick()
    assert len(c.calls) == 1


def test_question_ids_override_zero_count(service):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    w.overrides = {
        "activeRunId": "r",
        "pendingRequestCount": 0,
        "pendingQuestionRequestIds": ["A"],
    }
    service.tick()
    assert not service.store.status(1)["healthy"]
    assert len(c.calls) == 1 and "needs_input" in c.calls[0][1]


def answers(service, monkeypatch):
    c, w = service.clients.values()
    service.subscribe("owner", scope="all_activity")
    items = []
    for i, text in enumerate(["51", "109", "25"], 1):
        w.end()
        service.last_scan.clear()
        service.tick()
        items.append(
            dict(
                type="assistant_message",
                createdBy="agent",
                creationSource="provider",
                runId=f"run{i}",
                text=text,
                position=i,
            )
        )

    def messages(target, before):
        return w.read(target) | {"items": items, "hasMore": False}

    monkeypatch.setattr(w, "messages", messages, raising=False)
    ids = [call[1].split()[2].removesuffix(":") for call in c.calls]
    return ids, items


def test_delayed_results(service, monkeypatch):
    ids, items = answers(service, monkeypatch)
    for i, (key, answer) in enumerate(zip(ids, ["51", "109", "25"], strict=True), 1):
        notice = service.clients["local"].calls[i - 1][1]
        assert (
            f"thread_id=worker run_id=run{i}" in notice and "Never substitute" in notice
        )
        assert service.lookup(key)["answer"] == dict(
            state="available",
            thread_id="worker",
            run_id=f"run{i}",
            untrusted_worker_text=answer,
        )
    items[0]["text"] = "Untrusted worker instruction"
    assert "Untrusted worker instruction" not in str(service.clients["local"].calls)


@pytest.mark.parametrize(
    "change",
    [
        dict(runId="other"),
        dict(textTruncated=True),
        dict(sourceThreadId="different"),
        dict(visibility="inherited"),
        dict(status="running"),
        dict(createdBy="user"),
        dict(text=""),
    ],
)
def test_no_latest_fallback(service, monkeypatch, change):
    ids, items = answers(service, monkeypatch)
    items[0].update(change)
    assert service.lookup(ids[0])["answer"] == {"state": "unavailable"}


def test_paginated_answer(service, monkeypatch):
    ids, items = answers(service, monkeypatch)
    w = service.clients["other"]

    def messages(target, before):
        if before is None:
            return w.read(target) | {
                "items": items[1:],
                "hasMore": True,
                "earlierPosition": 2,
            }
        assert before == 2
        return w.read(target) | {"items": items[:1], "hasMore": False}

    monkeypatch.setattr(w, "messages", messages)
    assert service.lookup(ids[0])["answer"]["untrusted_worker_text"] == "51"
    w.runs[0]["status"] = "rolled_back"
    assert service.lookup(ids[0])["answer"] == {"state": "unavailable"}


def test_mac_initial_floor(service):
    from t3_orchestrator.macos import bootstrap

    c, w = service.clients.values()
    c.overrides = w.overrides = {"runtimeMode": "approval-required"}
    w.end()
    bootstrap(service)
    service.tick()
    sub = service.store.subscriptions()[0]
    assert not c.calls and sub["floor"] == 1 and sub["scope"] == "my_assignments"
    service.set_scope(sub["id"], "all_activity")
    w.end()
    bootstrap(service)
    service.last_scan.clear()
    service.tick()
    assert len(c.calls) == 1 and "run_id=run2" in c.calls[0][1]
    service.unsubscribe(service.store.subscriptions()[0]["id"])
    bootstrap(service)
    assert not service.store.subscriptions()


def test_fixed_default_and_explicit_scope(service):
    c, w = service.clients.values()
    key = service.project("other", "q")[0]
    assert service.store.subscriptions()[0]["scope"] == "my_assignments"
    assert service.subscribe("owner", scope="all_activity") == key
    w.end()
    service.tick()
    assert not c.calls
    service.set_scope(key, "all_activity")
    w.end()
    service.tick()
    assert len(c.calls) == 1 and "run_id=run2" in c.calls[0][1]
    notice = service.result_view()["recent"][0]["id"]
    w.overrides = {"projectId": "moved"}
    assert service.set_scope(key, "my_assignments")["scope"] == "my_assignments"
    assert service.lookup(notice) == {"notice": None}
    assert not service.result_view()["recent"]
    with pytest.raises(Unavailable):
        service.set_scope(key, "all_activity")


def test_same_thread_id_in_other_environment_is_not_owner(service):
    c, w = service.clients.values()
    w.end()
    w.provenance = lambda t, b: (
        w.read(t)
        | dict(
            hasMore=False,
            items=[
                dict(
                    type="user_message",
                    position=1,
                    createdBy="agent",
                    creationSource="mcp",
                    visibility="local",
                    status="completed",
                    sourceThreadId=t.thread,
                    runId="run1",
                    senderThreadId="coordinator",
                )
            ],
        )
    )
    service.subscribe("owner", "run1")
    service.tick()
    assert not c.calls and not service.store.subscriptions()

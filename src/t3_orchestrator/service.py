"""Subscriptions, fenced sends and reconciliation of T3 milestones."""

import time
from uuid import uuid4

from t3_orchestrator.answers import (
    check_coordinator_mode,
    check_target,
    check_worker_mode,
    exact_answer,
    wake_text,
)
from t3_orchestrator.ledger import digest
from t3_orchestrator.privacy import ALL, MINE, assigned, sources, visible
from t3_orchestrator.upstream import STREAMS, T3, Unavailable, wake_ceiling

ENDED = {"completed", "failed", "cancelled", "interrupted", "rolled_back"}


def pending_input(thread):
    count = thread["pendingRequestCount"]
    if type(count) is not int or count < 0:
        raise Unavailable()
    return bool(count or thread.get("pendingQuestionRequestIds"))


def input_identity(thread, episode):
    return digest(
        "input", episode, sorted(thread.get("pendingQuestionRequestIds") or [])
    )


def idle(thread):
    return (
        thread.get("status") in {"idle", "completed"}
        and thread["activeRunId"] is None
        and not pending_input(thread)
        and not thread.get("pendingBackgroundTasks")
        and not thread.get("blockedOnThreadWait")
        and all(thread[k] is False for k in ("archived", "settled", "snoozed"))
    )


class Service:
    def __init__(self, config, ledger):
        self.config = config
        self.store = ledger
        self.clients = {k: T3(v) for k, v in config.environments.items()}
        self.last_scan = {}
        self.launched = set()

    def inspect(self, target):
        view = self.clients[target.environment].read(target)
        t = view["thread"]
        check_target(target, t)
        if (
            self.config.environments[target.environment].token_env
            == "T3_TOKEN_MAC_KEYCHAIN"
        ):
            if target == self.config.coordinator:
                check_coordinator_mode(t)
            else:
                check_worker_mode(t)
        return t, view["recentRuns"]

    def visible(self, row, cache=None):
        if row["worker"] not in self.config.workers:
            return False
        target = self.config.workers[row["worker"]]
        return visible(
            self.store.db,
            self.config.coordinator,
            target,
            self.clients[target.environment],
            row,
            self.launched,
            cache,
        )

    def result_view(self):
        view = self.store.dashboard(self.config.interval)
        cache = {}
        for field in ("pending", "recent"):
            view[field] = [row for row in view[field] if self.visible(row, cache)]
        return view

    def lookup(self, notice_id):
        notice = self.store.notice(notice_id)
        if notice is None or not self.visible(notice):
            return {"notice": None}
        target = self.config.workers[notice["worker"]]
        return {
            "notice": notice,
            "target": target.model_dump(),
            "answer": exact_answer(
                self.clients[target.environment],
                target,
                notice,
                scoped=self.config.environments[target.environment].token_env
                == "T3_TOKEN_MAC_KEYCHAIN",
            ),
        }

    def subscribe(self, worker, run=None, scope=MINE):
        view = self.inspect(self.config.workers[worker])
        with self.store.db:
            return self.add(worker, view, run, scope)

    def project(self, environment, project, scope=MINE):
        workers = {
            k: self.inspect(v)
            for k, v in self.config.workers.items()
            if (v.environment, v.project) == (environment, project)
        }
        if not workers:
            raise ValueError()
        with self.store.db:
            return [self.add(k, v, None, scope) for k, v in workers.items()]

    def add(self, worker, view, run, scope=MINE):
        t, runs = view
        if run and not any(r["runId"] == run for r in runs):
            raise ValueError()
        # Include active and queued work at registration. Ignore older completions.
        floor = min(
            [r["ordinal"] - 1 for r in runs if r["status"] not in ENDED]
            + [t["runCount"]]
        )
        return self.register(worker, run, floor, floor, scope)

    def register(self, worker, run, floor, checkpoint, scope=MINE):
        existing = self.store.rows(
            "SELECT id FROM subscriptions WHERE worker=? AND run IS ? AND state='active'",
            worker,
            run,
        )
        if existing:
            return existing[0]["id"]
        key = uuid4().hex
        self.store.sql(
            "INSERT INTO subscriptions VALUES(?,?,?,?,?,'active',?)",
            (key, worker, run, floor, checkpoint, scope),
        )
        self.store.block("scan:" + worker, "snapshot required")
        self.last_scan.pop(worker, None)
        return key

    def set_scope(self, key, scope):
        s = self.store
        (sub,) = s.rows(
            "SELECT * FROM subscriptions WHERE id=? AND state='active' AND run IS NULL",
            key,
        )
        if scope not in (MINE, ALL):
            raise ValueError()
        if sub["scope"] != scope:
            worker = sub["worker"]
            # A coordinator must be able to withdraw broad access even when
            # the worker is offline. Broadening always needs a fresh boundary.
            floor = max(sub["floor"], sub["checkpoint"])
            try:
                t, _ = self.inspect(self.config.workers[worker])
                floor = max(floor, t["runCount"])
            except Exception:
                if scope != MINE:
                    raise
            with s.db:
                self.revoke(key)
                s.sql(
                    "UPDATE subscriptions SET scope=?, floor=?, checkpoint=? WHERE id=?",
                    (scope, floor, floor, key),
                )
                s.block("scan:" + worker, "snapshot required")
                s.block("input:" + worker)
                s.block("closed:" + worker)
        return {"subscription": key, "scope": scope}

    def revoke(self, key):
        s = self.store
        s.sql("DELETE FROM interests WHERE subscription=?", (key,))
        s.sql(
            "UPDATE results SET state='cancelled' WHERE state='pending' AND NOT EXISTS (SELECT 1 FROM interests WHERE result=results.id)"
        )
        s.block("history:" + key)

    def unsubscribe(self, key):
        s = self.store
        with s.db:
            updated = s.sql(
                "UPDATE subscriptions SET state='cancelled' WHERE id=? AND state!='cancelled'",
                (key,),
            ).rowcount
            self.revoke(key)
            return bool(updated)

    def assign(self, worker, message, request):
        target = self.config.workers[worker]
        if not message.strip() or not request:
            raise ValueError()
        s = self.store
        fingerprint = digest(worker, message)
        previous = s.rows("SELECT * FROM assignments WHERE request=?", request)
        if previous:
            if previous[0]["digest"] != fingerprint:
                raise ValueError()
            return self.receipt(request)
        t, _ = self.inspect(target)
        if not idle(t):
            return {"state": "deferred", "request": request}
        with s.db:
            s.sql(
                "INSERT INTO assignments VALUES(?,?,?,'sending',NULL)",
                (request, worker, fingerprint),
            )
        try:
            run = self.clients[target.environment].send(
                target,
                message,
                digest(
                    "assign", self.config.coordinator.thread, target.thread, request
                ),
            )
        except Exception:
            s.recover()
        else:
            with s.db:
                s.sql(
                    "UPDATE assignments SET state='accepted', run=? WHERE request=?",
                    (run, request),
                )
                self.register(worker, run, 0, t["runCount"])
        return self.receipt(request)

    def receipt(self, request):
        return self.store.rows(
            """SELECT a.request,a.worker,a.state,a.run,s.id AS subscription
            FROM assignments a LEFT JOIN subscriptions s ON s.worker=a.worker AND s.run=a.run
            WHERE a.request=? ORDER BY s.rowid LIMIT 1""",
            request,
        )[0]

    def record(self, sub, run, outcome, identity=None):
        s = self.store
        key = digest(sub["worker"], run, identity or "settlement")
        s.sql(
            """INSERT INTO results VALUES(?,?,?,?,'pending',NULL,?)
               ON CONFLICT(id) DO UPDATE SET state='pending',created=excluded.created
               WHERE results.state='resolved'""",
            (key, sub["worker"], run, outcome, time.time()),
        )
        s.sql("INSERT OR IGNORE INTO interests VALUES(?,?)", (key, sub["id"]))
        if sub["run"] and outcome in ENDED:
            s.sql("UPDATE subscriptions SET state='finished' WHERE id=?", (sub["id"],))

    def reconcile(self, worker, subs):
        s = self.store
        t, runs = self.inspect(self.config.workers[worker])
        count = t["runCount"]
        first = min((r["ordinal"] for r in runs), default=count + 1)
        pending = pending_input(t)
        active = t["activeRunId"]
        target = self.config.workers[worker]
        inputs = (
            sources(self.clients[target.environment], target)
            if any(sub["scope"] == MINE for sub in subs)
            else {}
        )
        ordinals = {r["runId"]: r["ordinal"] for r in runs}

        def eligible(sub, run):
            if sub["run"]:
                if sub["run"] != run:
                    return False
            elif sub["floor"] and ordinals.get(run, 0) <= sub["floor"]:
                return False
            return sub["scope"] == ALL or assigned(
                s.db,
                self.config.coordinator,
                target,
                worker,
                run,
                inputs,
                self.launched,
            )

        pending = pending and any(eligible(sub, active) for sub in subs)
        with s.db:
            s.block("read:" + worker)
            # T3 approval snapshots can omit request IDs. Allocate a fresh identity
            # when a new pending episode begins, stable across process restarts.
            if pending:
                existing = s.rows(
                    "SELECT identity FROM episodes WHERE worker=?", worker
                )
                episode = existing[0]["identity"] if existing else uuid4().hex
                s.sql("INSERT OR IGNORE INTO episodes VALUES(?,?)", (worker, episode))
                identity = input_identity(t, episode)
            else:
                s.sql("DELETE FROM episodes WHERE worker=?", (worker,))
            s.block("input:" + worker, "pending input" if pending else None)
            if not pending:
                s.sql(
                    "UPDATE results SET state='resolved' WHERE worker=? AND outcome='needs_input' AND state='pending'",
                    (worker,),
                )
            closed = (t["archived"] or t["settled"]) and any(
                eligible(sub, t.get("latestRunId")) for sub in subs
            )
            s.block("closed:" + worker, "archived or settled" if closed else None)
            for sub in subs:
                exact = sub["run"]
                if exact and not any(r["runId"] == exact for r in runs):
                    s.block("history:" + sub["id"], "run missing from recent history")
                if not exact and (
                    first > sub["checkpoint"] + 1 or count < sub["checkpoint"]
                ):
                    s.block("history:" + sub["id"], "incomplete run history")
                if pending and eligible(sub, active):
                    self.record(sub, active, "needs_input", identity)
                if closed and eligible(sub, t.get("latestRunId")):
                    self.record(sub, t.get("latestRunId"), "closed", "closed")
                for r in sorted(runs, key=lambda r: r["ordinal"]):
                    if r["status"] in ENDED:
                        if eligible(sub, r["runId"]):
                            self.record(sub, r["runId"], r["status"])
                        elif exact == r["runId"]:
                            s.sql(
                                "UPDATE subscriptions SET state='finished' WHERE id=?",
                                (sub["id"],),
                            )
                # Keep the oldest unsettled ordinal in the next audit window.
                frontier = min(
                    [r["ordinal"] - 1 for r in runs if r["status"] not in ENDED]
                    + [count]
                )
                s.sql(
                    "UPDATE subscriptions SET checkpoint=? WHERE id=?",
                    (frontier, sub["id"]),
                )
        self.last_scan[worker] = time.monotonic()

    def consume(self, env, name, targets):
        s = self.store
        key = "poll:" + env + ":" + name
        old = s.rows("SELECT cursor FROM streams WHERE env=? AND name=?", env, name)
        cursor = old[0]["cursor"] if old else None
        page = self.clients[env].poll(
            name, [t.thread for t in targets.values()], cursor
        )
        if not page["cursor"] or not isinstance(page["events"], list):
            raise Unavailable()
        dirty = set()
        for event in page["events"]:
            data = event["data"]
            if (
                event["name"] != name
                or data["type"] != name
                or data["isSubagentChild"] is not False
                or data["parentThreadId"] is not None
            ):
                continue
            dirty.update(
                w
                for w, t in targets.items()
                if (t.thread, t.project) == (data["threadId"], data["projectId"])
            )
        if not cursor or page["truncated"]:
            dirty.update(targets)
        # Record the need for a fresh snapshot atomically with advancing the cursor.
        with s.db:
            for worker in dirty:
                s.block("scan:" + worker, "snapshot required")
            if page["truncated"]:
                s.block(
                    "gap:" + env + ":" + name,
                    "event retention exceeded; inspect recovered history",
                )
            s.sql(
                "INSERT OR REPLACE INTO streams VALUES(?,?,?,?)",
                (env, name, page["cursor"], time.time()),
            )
            s.block(key)
        return page["hasMore"]

    def tick(self):
        s = self.store
        subs = s.subscriptions()
        watched = {x["worker"] for x in subs}
        for env in self.clients:
            targets = {
                k: v for k, v in self.config.workers.items() if v.environment == env
            }
            if not targets:
                continue
            for name in STREAMS:
                try:
                    for _ in range(5):
                        if not self.consume(env, name, targets):
                            break
                except Exception:
                    with s.db:
                        s.block(
                            "poll:" + env + ":" + name, "unavailable or invalid stream"
                        )
        for worker in self.config.workers:
            if worker not in watched:
                with s.db:
                    for prefix in ("read:", "input:", "closed:", "scan:"):
                        s.block(prefix + worker)
                continue
            if time.monotonic() - self.last_scan.get(
                worker, float("-inf")
            ) < 30 and not s.rows(
                "SELECT 1 FROM blockers WHERE id=?", "scan:" + worker
            ):
                continue
            try:
                self.reconcile(worker, [x for x in subs if x["worker"] == worker])
                with s.db:
                    s.block("scan:" + worker)
            except Exception:
                with s.db:
                    s.block("read:" + worker, "snapshot unavailable or out of scope")
        self.deliver()
        with s.db:
            s.sql("UPDATE settings SET heartbeat=?", (time.time(),))

    def still_current(self, row, source):
        if row["outcome"] == "closed":
            return (source["archived"] or source["settled"]) and source.get(
                "latestRunId"
            ) == row["run"]
        if row["outcome"] != "needs_input":
            return True
        if not pending_input(source) or source["activeRunId"] != row["run"]:
            return False
        episode = self.store.sql(
            "SELECT identity FROM episodes WHERE worker=?", (row["worker"],)
        ).fetchone()
        return episode is not None and row["id"] == digest(
            row["worker"], row["run"], input_identity(source, episode["identity"])
        )

    def deliver(self):
        s = self.store
        # A missing source must not starve unrelated routes.
        rows = s.rows("SELECT * FROM results WHERE state='pending' ORDER BY created")
        with s.db:
            s.block("coordinator")
            for old in s.rows("SELECT id FROM blockers WHERE id LIKE 'source:%'"):
                s.block(old["id"])
        target = self.config.coordinator
        failed = set()
        for row in rows:
            worker = row["worker"]
            if worker in failed:
                continue
            try:
                message = wake_text(row, self.config.workers[worker])
                source, _ = self.inspect(self.config.workers[worker])
                if not self.visible(row):
                    with s.db:
                        s.sql(
                            "UPDATE results SET state='cancelled' WHERE id=?",
                            (row["id"],),
                        )
                    continue
                if not self.still_current(row, source):
                    with s.db:
                        s.sql(
                            "UPDATE results SET state='resolved' WHERE id=?",
                            (row["id"],),
                        )
                        s.block("scan:" + worker, "snapshot required")
                    continue
                break
            except Exception:
                failed.add(worker)
                with s.db:
                    s.block("source:" + worker, "source unavailable or out of scope")
        else:
            return
        try:
            t, _ = self.inspect(target)
            if not idle(t):
                with s.db:
                    s.block("coordinator", "busy, pending input or inactive")
                return
            if (
                self.config.environments[target.environment].token_env
                == "T3_TOKEN_MAC_KEYCHAIN"
            ):
                mode = t["runtimeMode"]
                ceiling = wake_ceiling(self.clients[target.environment].credential())
                if ceiling is None or (
                    mode != "approval-required" and ceiling not in (mode, "full-access")
                ):
                    with s.db:
                        s.block(
                            "coordinator",
                            f"OAuth access insufficient or unverified for {mode} wake",
                        )
                    return
        except Exception:
            with s.db:
                s.block("coordinator", "coordinator unavailable or out of scope")
            return
        with s.db:
            s.sql("UPDATE results SET state='sending' WHERE id=?", (row["id"],))
        try:
            wake = self.clients[target.environment].send(
                target, message, digest("wake", row["id"])
            )
        except Exception:
            s.recover()
        else:
            with s.db:
                s.sql(
                    "UPDATE results SET state='delivered',wake=? WHERE id=?",
                    (wake, row["id"]),
                )

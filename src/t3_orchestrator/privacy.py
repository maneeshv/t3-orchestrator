"""Run-specific attribution. No prompt text is used for authorization."""

from collections import defaultdict
from typing import Literal

from t3_orchestrator.answers import check_target
from t3_orchestrator.upstream import Unavailable

Scope = Literal["my_assignments", "all_activity"]
MINE = "my_assignments"
ALL = "all_activity"


def sources(client, target):
    """Require complete input history. A second input may be a steer."""
    inputs = defaultdict(list)
    before = None
    for _ in range(20):
        page = client.provenance(target, before)
        check_target(target, page["thread"])
        items = page["items"]
        positions = [i["position"] for i in items]
        if len(set(positions)) != len(positions) or (
            before is not None and positions and max(positions) >= before
        ):
            raise Unavailable()
        for item in items:
            if item["type"] == "user_message":
                if not item.get("runId"):
                    raise Unavailable()
                inputs[item["runId"]].append(
                    {
                        k: item.get(k)
                        for k in (
                            "createdBy",
                            "creationSource",
                            "visibility",
                            "sourceThreadId",
                            "status",
                            "senderThreadId",
                        )
                    }
                )
        if page["hasMore"] is False:
            return inputs
        if not positions or page.get("earlierPosition") != min(positions):
            raise Unavailable()
        before = min(positions)
    raise Unavailable()


def assigned(db, owner, target, worker, run, inputs, launched):
    if not run or len(inputs.get(run, [])) != 1:
        return False
    msg = inputs[run][0]
    if (
        msg.get("createdBy") != "agent"
        or msg.get("creationSource") != "mcp"
        or msg.get("visibility") != "local"
        or msg.get("sourceThreadId") != target.thread
        or msg.get("status") != "completed"
    ):
        return False
    sender = msg.get("senderThreadId")
    if sender is not None:
        return owner.environment == target.environment and sender == owner.thread
    # Outside-agent launches and queue sends have no native thread sender.
    return (worker, run) in launched or db.execute(
        "SELECT 1 FROM assignments WHERE worker=? AND run=? AND state='accepted'",
        (worker, run),
    ).fetchone() is not None


def visible(db, owner, target, client, row, launched, cache=None):
    if row["state"] in ("cancelled", "resolved", "abandoned"):
        return False
    grants = db.execute(
        """SELECT s.scope FROM interests i JOIN subscriptions s ON i.subscription=s.id
        WHERE i.result=? AND s.worker=? AND s.state IN ('active','finished')
        AND (s.run IS NULL OR s.run=?)""",
        (row["id"], row["worker"], row["run"]),
    ).fetchall()
    if any(g[0] == ALL for g in grants):
        return True
    if not any(g[0] == MINE for g in grants):
        return False
    if cache is None:
        cache = {}
    worker = row["worker"]
    if worker not in cache:
        cache[worker] = sources(client, target)
    return assigned(db, owner, target, worker, row["run"], cache[worker], launched)

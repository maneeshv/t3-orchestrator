"""A deterministic ACP driver using only the disposable T3 command relay."""

import json
import os
import subprocess
import sys
import uuid


def invoke(spec, action):
    env = {**os.environ, **{x["name"]: x["value"] for x in spec["env"]}}
    p = subprocess.Popen(
        [spec["command"], *spec["args"]],
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )

    def rpc(method, params, idx):
        d = dict(jsonrpc="2.0", method=method, params=params)
        if idx:
            d["id"] = idx
        p.stdin.write(json.dumps(d) + "\n")
        p.stdin.flush()
        if idx:
            return json.loads(p.stdout.readline())["result"]

    try:
        rpc(
            "initialize",
            dict(
                protocolVersion="2025-11-25",
                capabilities={},
                clientInfo=dict(name="test", version="1"),
            ),
            1,
        )
        rpc("notifications/initialized", {}, None)
        names = {t["name"] for t in rpc("tools/list", {}, 2)["tools"]}
        if spec["name"] == "orchestration":
            assert names == {
                "set_subscription_scope",
                "launch_and_subscribe",
                "list_subscriptions",
                "subscribe_thread",
                "unsubscribe_thread",
                "get_pending_results",
            }
        name, args = json.loads(action)
        r = rpc("tools/call", dict(name=name, arguments=args), 3)
        return r.get("structuredContent") or json.loads(r["content"][0]["text"])
    finally:
        p.terminate()
        p.wait(timeout=3)


def emit(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)


if "--version" in sys.argv:
    print("0.1.0")
    sys.exit()
for line in sys.stdin:
    msg = json.loads(line)
    if "id" not in msg or "method" not in msg:
        continue
    result = {}
    if msg["method"] == "initialize":
        result = dict(
            protocolVersion=1,
            agentCapabilities={},
            authMethods=[],
            agentInfo=dict(name="fixture", version="0.1.0"),
        )
    elif msg["method"] == "session/new":
        servers = msg["params"].get("mcpServers", [])
        result = dict(
            sessionId=str(uuid.uuid4()),
            models=dict(
                currentModelId="default",
                availableModels=[dict(modelId="default", name="fixture")],
            ),
        )
    elif msg["method"] == "session/prompt":
        params = msg["params"]
        prompt = "\n".join(x.get("text", "") for x in params["prompt"])
        reply = "ACK"
        if "CALL:" in prompt:
            try:
                action = prompt.rsplit("CALL:", 1)[1].splitlines()[0]
                name = (
                    "t3-code"
                    if json.loads(action)[0] == "t3_thread_send"
                    else "orchestration"
                )
                server = next(x for x in servers if x["name"] == name)
                reply = json.dumps(invoke(server, action))
            except Exception as exc:
                reply = json.dumps({"error": type(exc).__name__})
        elif "VALUE:" in prompt:
            reply = prompt.rsplit("VALUE:", 1)[1].split()[0]
        emit(
            method="session/update",
            params=dict(
                sessionId=params["sessionId"],
                update=dict(
                    sessionUpdate="agent_message_chunk",
                    content=dict(type="text", text=reply),
                ),
            ),
        )
        result = {"stopReason": "end_turn"}
    emit(id=msg["id"], result=result)

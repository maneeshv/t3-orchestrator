"""Local ACP responder. No tools, networking or access to the event bridge."""

import json
import sys
import time
import uuid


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
    method = msg["method"]
    if method == "initialize":
        result = {
            "protocolVersion": 1,
            "agentCapabilities": {},
            "authMethods": [],
            "agentInfo": {"name": "fixture", "version": "0.1.0"},
        }
    elif method == "session/new":
        result = {
            "sessionId": str(uuid.uuid4()),
            "models": {
                "currentModelId": "default",
                "availableModels": [{"modelId": "default", "name": "fixture"}],
            },
        }
    elif method == "session/prompt":
        params = msg["params"]
        prompt = "\n".join(x.get("text", "") for x in params["prompt"])
        marker = prompt.split("POC-")[-1].split()[0][:48]
        if marker == "approval":
            emit(
                id=9001,
                method="session/request_permission",
                params={
                    "sessionId": params["sessionId"],
                    "toolCall": {
                        "toolCallId": "test-only",
                        "title": "Fixture permission",
                        "kind": "other",
                        "status": "pending",
                    },
                    "options": [
                        {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                        {"optionId": "deny", "name": "Reject", "kind": "reject_once"},
                    ],
                },
            )
            continue
        if marker == "busy":
            time.sleep(6)
        if marker == "fail":
            emit(id=msg["id"], error={"code": -32000, "message": "fixture failure"})
            continue
        emit(
            method="session/update",
            params={
                "sessionId": params["sessionId"],
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "ACK " + marker},
                },
            },
        )
        result = {"stopReason": "end_turn"}
    emit(id=msg["id"], result=result)

"""Stateless T3 outside-agent MCP, with no proxy, redirects or write retries."""

import base64
import http.client
import json
import os
import tomllib
from pathlib import Path
from typing import Annotated
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, model_validator

Id = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_:%.@-]{1,512}$")]
VERSION = "2026-07-28"
STREAMS = ("thread.run_settled", "thread.needs_input", "thread.input_resolved")


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Endpoint(Strict):
    url: str
    token_env: Annotated[str, Field(pattern=r"^T3_TOKEN_[A-Z0-9_]+$")]

    @model_validator(mode="after")
    def safe(self):
        u = urlsplit(self.url)
        if (
            not u.hostname
            or u.username is not None
            or u.password is not None
            or u.path != "/mcp"
            or u.fragment
            or u.query
            or not (
                u.scheme == "https"
                or (u.scheme == "http" and u.hostname in ("127.0.0.1", "::1"))
            )
        ):
            raise ValueError("expected HTTPS or literal loopback HTTP MCP endpoint")
        return self


class Target(Strict):
    environment: Id
    project: Id
    thread: Id


class Config(Strict):
    environments: dict[Id, Endpoint]
    coordinator: Target | None = None
    workers: dict[Id, Target] = Field(default_factory=dict)
    interval: int = Field(default=5, ge=1, le=300)

    @property
    def primary(self):
        if self.coordinator is not None:
            return self.coordinator.environment
        return next(iter(self.environments))

    @model_validator(mode="after")
    def routes(self):
        endpoints = list(self.environments.values())
        if len({e.url for e in endpoints}) != len(endpoints) or len(
            {e.token_env for e in endpoints}
        ) != len(endpoints):
            raise ValueError("duplicate endpoint or credential source")
        if self.coordinator is None:
            if (
                self.workers
                or len(endpoints) != 1
                or endpoints[0].token_env != "T3_TOKEN_MAC_KEYCHAIN"
            ):
                raise ValueError("only the local scoped relay may omit fixed routes")
            return self
        targets = [self.coordinator, *self.workers.values()]
        if (
            not self.workers
            or len({t.thread for t in targets}) != len(targets)
            or any(t.environment not in self.environments for t in targets)
        ):
            raise ValueError("invalid or overlapping routes")
        return self

    @classmethod
    def load(cls, path: Path):
        if (
            path.is_symlink()
            or path.stat().st_uid != os.getuid()
            or path.stat().st_mode & 0o077
        ):
            raise ValueError("private config required")
        return cls.model_validate(tomllib.loads(path.read_text()))


class Unavailable(Exception):
    pass


COORDINATOR_MODES = ("approval-required", "auto", "full-access")


def wake_ceiling(credential):
    """T3 0.1.18 session metadata can veto a send, never authorize one.

    The server still verifies the bearer, caller limits and current thread
    policy. Do not log credentials, claims or parsing exceptions.
    """
    try:
        encoded, signature = credential.split(".")
        claims = json.loads(
            base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
        )
        if (
            signature
            and claims["kind"] == "session"
            and claims["v"] == 1
            and isinstance(claims["scopes"], list)
            and "orchestration:operate" in claims["scopes"]
            and claims["rtc"] in (*COORDINATOR_MODES, "auto-accept-edits")
        ):
            return claims["rtc"]
    except (ValueError, KeyError, TypeError, AttributeError):
        pass
    return None


class T3:
    def __init__(self, endpoint):
        self.endpoint = endpoint

    def credential(self):
        if self.endpoint.token_env == "T3_TOKEN_MAC_KEYCHAIN":
            from t3_orchestrator.macos import keychain, verify_server

            verify_server(self.endpoint.url)
            return keychain(self.endpoint.url)
        return os.environ[self.endpoint.token_env]

    def rpc(self, method, name, args, **extra):
        url = urlsplit(self.endpoint.url)
        cls = (
            http.client.HTTPSConnection
            if url.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = cls(url.hostname, url.port, timeout=8)
        meta = {
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientCapabilities": {
                "extensions": {"io.modelcontextprotocol/events": {}}
            },
        }
        body = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": dict(_meta=meta, name=name, arguments=args, **extra),
        }
        try:
            conn.request(
                "POST",
                "/mcp",
                json.dumps(body),
                {
                    "Authorization": "Bearer " + self.credential(),
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                    "Mcp-Method": method,
                    "Mcp-Name": name,
                    "Mcp-Protocol-Version": VERSION,
                },
            )
            response = conn.getresponse()
            if response.status != 200:
                raise Unavailable()
            payload = json.loads(response.read(4 * 1024 * 1024))
            result = payload["result"]
            if (
                payload["id"] != 1
                or result.get("isError")
                or result["resultType"] != "complete"
                or result["_meta"]["io.modelcontextprotocol/serverInfo"]
                != {"name": "T3 Code", "version": "0.1.18"}
            ):
                raise Unavailable()
            return result if method == "events/poll" else result["structuredContent"]
        except Exception:
            raise Unavailable() from None
        finally:
            conn.close()

    def poll(self, name, threads, cursor):
        return self.rpc(
            "events/poll",
            name,
            {"threadIds": threads},
            **({"cursor": cursor} if cursor else {}),
        )

    def read(self, target):
        return self.rpc(
            "tools/call",
            "t3_thread_read",
            {
                "threadId": target.thread,
                "limit": 1,
                "maxCharsPerItem": 64,
                "runLimit": 50,
            },
        )

    def identify(self, thread):
        return self.rpc(
            "tools/call",
            "t3_thread_read",
            {"threadId": thread, "limit": 1, "maxCharsPerItem": 64},
        )["thread"]

    def launch(self, project, title, message, snapshot, key):
        return self.rpc(
            "tools/call",
            "t3_thread_launch",
            {
                "projectId": project,
                "title": title,
                "message": message,
                "clientRequestId": key,
                "runtimeMode": "approval-required",
                "interactionMode": "default",
                "modelSelection": {
                    "instanceId": snapshot["providerInstanceId"],
                    "model": snapshot["model"],
                },
            },
        )

    def provenance(self, target, before):
        return self.rpc(
            "tools/call",
            "t3_thread_read",
            {
                "threadId": target.thread,
                "view": "messages",
                "limit": 100,
                "maxCharsPerItem": 64,
                "runLimit": 50,
                **({"beforePosition": before} if before is not None else {}),
            },
        )

    def messages(self, target, before):
        return self.rpc(
            "tools/call",
            "t3_thread_read",
            {
                "threadId": target.thread,
                "view": "messages",
                "limit": 25,
                "maxCharsPerItem": 20000,
                "runLimit": 50,
                **({"beforePosition": before} if before is not None else {}),
            },
        )

    def send(self, target, message, key):
        result = self.rpc(
            "tools/call",
            "t3_thread_send",
            {
                "threadId": target.thread,
                "message": message,
                "mode": "queue",
                "clientRequestId": key,
            },
        )
        if (
            result["threadId"] != target.thread
            or result["delivery"] not in ("started", "queued")
            or not result["runId"]
        ):
            raise Unavailable()
        return result["runId"]

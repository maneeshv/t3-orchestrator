"""Interactive local T3 sign-in and private macOS Keychain storage."""

import base64
import ctypes as ct
import hashlib
import http.client
import json
import os
import secrets
import subprocess
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

from t3_orchestrator.upstream import Unavailable

SERVICE = b"local.t3-orchestrator"
APP = "/Applications/T3 Code (Beta).app/Contents/MacOS/T3 Code (Beta)"


def verify_server(url):
    """Do not hand a bearer to a recycled local port."""
    runtime = Path.home() / ".t3/userdata/server-runtime.json"
    info = json.loads(runtime.read_text())
    port = info["port"]
    if (
        info["serverVersion"] != "0.1.18"
        or url != f"http://127.0.0.1:{int(port)}/mcp"
        or info["origin"] != url[:-4]
        or runtime.stat().st_uid != os.getuid()
    ):
        raise Unavailable()
    pid = str(int(info["pid"]))

    def read(*args):
        return subprocess.check_output(
            args, timeout=3, stderr=subprocess.DEVNULL, text=True
        ).strip()

    if (
        read("/bin/ps", "-p", pid, "-o", "comm=") != APP
        or "p" + pid
        not in read(
            "/usr/sbin/lsof",
            "-nP",
            "-a",
            "-p",
            pid,
            f"-iTCP:{port}",
            "-sTCP:LISTEN",
            "-Fp",
        ).splitlines()
    ):
        raise Unavailable()
    return int(pid)


def keychain(url, value=None, *, remove=False):
    """Use Security.framework directly so secrets never enter child arguments."""
    sec = ct.CDLL("/System/Library/Frameworks/Security.framework/Security")
    cf = ct.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
    account = url.encode("ascii")
    common = (None, len(SERVICE), SERVICE, len(account), account)
    length = ct.c_uint32()
    data = ct.c_void_p()
    item = ct.c_void_p()
    if sec.SecKeychainSetUserInteractionAllowed(False) != 0:
        raise Unavailable()
    status = sec.SecKeychainFindGenericPassword(
        *common, ct.byref(length), ct.byref(data), ct.byref(item)
    )
    if status == -25300 and value:
        encoded = value.encode("ascii")
        if sec.SecKeychainAddGenericPassword(*common, len(encoded), encoded, None) != 0:
            raise Unavailable()
        return
    if status != 0:
        raise Unavailable()
    try:
        if remove:
            if sec.SecKeychainItemDelete(item) != 0:
                raise Unavailable()
        elif value:
            encoded = value.encode("ascii")
            if (
                sec.SecKeychainItemModifyAttributesAndData(
                    item, None, len(encoded), encoded
                )
                != 0
            ):
                raise Unavailable()
        else:
            return ct.string_at(data, length.value).decode("ascii")
    finally:
        sec.SecKeychainItemFreeContent(None, data)
        cf.CFRelease(item)


def post(url, path, body, form=False):
    verify_server(url)
    conn = http.client.HTTPConnection("127.0.0.1", urlsplit(url).port, timeout=8)
    try:
        conn.request(
            "POST",
            "/oauth/mcp/" + path,
            urlencode(body) if form else json.dumps(body),
            {
                "Content-Type": "application/x-www-form-urlencoded"
                if form
                else "application/json"
            },
        )
        response = conn.getresponse()
        if response.status not in (200, 201):
            raise Unavailable()
        return json.loads(response.read(65536))
    finally:
        conn.close()


def authorize(url):
    """User opens the T3 consent screen. No pairing or decision API."""
    state = secrets.token_urlsafe(32)
    verifier = secrets.token_urlsafe(48)
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
        .rstrip(b"=")
        .decode()
    )
    code = None

    class Callback(BaseHTTPRequestHandler):
        timeout = 5

        def log_message(self, *args):
            pass

        def do_GET(self):
            nonlocal code
            link = urlsplit(self.path)
            params = parse_qs(link.query)
            if self.headers.get("Host") != host:
                self.send_error(400)
                return
            if link.path == "/start":
                self.send_response(302)
                self.send_header("Location", authorization)
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            if (
                link.path != "/callback"
                or params.get("state") != [state]
                or params.get("iss", [url[:-4]]) != [url[:-4]]
            ):
                self.send_error(400)
                return
            code = params.get("code", [""])[0] if "error" not in params else ""
            self.send_response(200)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"Return to Terminal to check authorization.")

    with HTTPServer(("127.0.0.1", 0), Callback) as server:
        server.timeout = 1
        host = f"127.0.0.1:{server.server_port}"
        redirect = f"http://{host}/callback"
        client = post(
            url,
            "register",
            {"client_name": "T3 Orchestrator", "redirect_uris": [redirect]},
        )["client_id"]
        common = dict(client_id=client, redirect_uri=redirect, resource=url)
        authorization = (
            url[:-4]
            + "/oauth/mcp/authorize?"
            + urlencode(
                dict(
                    **common,
                    state=state,
                    response_type="code",
                    code_challenge=challenge,
                    code_challenge_method="S256",
                )
            )
        )
        subprocess.run(
            ["/usr/bin/open", f"http://{host}/start"], check=True, timeout=10
        )
        deadline = time.monotonic() + 300
        while code is None and time.monotonic() < deadline:
            server.handle_request()
    if not code:
        raise Unavailable()
    token = post(
        url,
        "token",
        dict(
            **common, grant_type="authorization_code", code=code, code_verifier=verifier
        ),
        True,
    )["access_token"]
    if not token:
        raise Unavailable()
    keychain(url, token)
    if keychain(url) != token:
        raise Unavailable()


def write_scoped_config(path):
    """Pin only the running local server. The relay supplies each owner."""
    runtime = Path.home() / ".t3/userdata/server-runtime.json"
    port = int(json.loads(runtime.read_text())["port"])
    url = f"http://127.0.0.1:{port}/mcp"
    verify_server(url)
    with path.open("x") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(
            f'[environments.local]\nurl = "{url}"\ntoken_env = "T3_TOKEN_MAC_KEYCHAIN"\n'
        )


def bootstrap(service):
    """Install ongoing subscriptions exactly once from an idle baseline."""
    store = service.store
    if service.config.coordinator is None or store.rows("SELECT 1 FROM bootstrap"):
        return
    from t3_orchestrator.service import idle

    targets = service.config.workers
    views = {name: service.inspect(t) for name, t in targets.items()}
    coordinator, _ = service.inspect(service.config.coordinator)
    if not idle(coordinator) or not all(
        idle(t) and t.get("runtimeMode") == "approval-required"
        for t, _ in views.values()
    ):
        raise Unavailable()
    with store.db:
        for worker, (thread, _) in views.items():
            floor = thread["runCount"]
            service.register(worker, None, floor, floor)
        store.sql("INSERT INTO bootstrap VALUES(?)", (time.time(),))


def login_tick(service, registry=None):
    store = service.store
    try:
        client = next(iter(service.clients.values()))
        client.credential()
        try:
            bootstrap(service)
        except Exception:
            # A fixed route may still be busy or awaiting approval. Other
            # coordinators are independent of its registration baseline.
            if registry is not None:
                registry.tick(include_base=False)
            raise
    except Exception:
        with store.db:
            store.block(
                "login",
                "Awaiting T3, Keychain authorization or idle coordinator and approval-required workers",
            )
            store.sql("UPDATE settings SET heartbeat=?", (time.time(),))
        return
    with store.db:
        store.block("login")
    if registry is not None:
        registry.tick()
    service.tick()

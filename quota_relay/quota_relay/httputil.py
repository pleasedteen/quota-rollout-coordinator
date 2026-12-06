"""Tiny JSON HTTP helpers built on the Python standard library.

Both the coordinator and every execution service embed one server instance.
A background thread is enough for the local simulation scale; all state
mutations are serialized inside each node's own SQLite/locking layer.
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional


class _Handler(BaseHTTPRequestHandler):
    # Filled in by make_server: (method, path) -> callable(payload, query)
    routes: dict[tuple[str, str], Callable[..., Any]] = {}

    def log_message(self, fmt: str, *args: Any) -> None:  # silence stderr noise
        return

    def _send(self, status: int, body: Any) -> None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            # the client vanished while we held its long-poll; nothing to do
            pass

    def _handle(self, method: str) -> None:
        raw_path, _, raw_query = self.path.partition("?")
        path = raw_path.rstrip("/") or "/"
        handler = self.routes.get((method, path))
        if handler is None:
            self._send(404, {"error": f"no route {method} {path}"})
            return
        payload: Any = {}
        if method in ("POST", "PUT"):
            try:
                raw = self.rfile.read(int(self.headers.get("Content-Length", 0) or 0))
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                self._send(400, {"error": f"bad json: {exc}"})
                return
        elif raw_query:
            from urllib.parse import parse_qs
            parsed = parse_qs(raw_query)
            payload = {k: v[0] for k, v in parsed.items()}
        try:
            result = handler(payload)
        except ApiError as exc:
            self._send(exc.status, {"error": exc.message})
        except Exception as exc:  # defensive: never kill the server thread
            self._send(500, {"error": f"{type(exc).__name__}: {exc}"})
        else:
            self._send(200, result if result is not None else {"ok": True})

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")


class ApiError(Exception):
    def __init__(self, message: str, status: int = 409, url: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.url = url


class HttpServer:
    """Embedded JSON HTTP server running in a daemon thread."""

    def __init__(self, host: str, port: int, routes: dict[tuple[str, str], Callable[..., Any]]):
        handler = type("BoundHandler", (_Handler,), {"routes": routes})
        ThreadingHTTPServer.allow_reuse_address = True
        self._httpd = ThreadingHTTPServer((host, port), handler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="http-server", daemon=True
        )
        self.port = self._httpd.server_address[1]

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


def request(method: str, url: str, payload: Optional[dict] = None, timeout: float = 5.0) -> Any:
    """Synchronous JSON request client; raises ApiError-like exceptions on failure."""
    import urllib.error
    import urllib.request

    data = None
    headers = {"Content-Type": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8")).get("error", str(exc))
        except Exception:
            detail = str(exc)
        raise ApiError(detail, status=exc.code, url=url) from exc

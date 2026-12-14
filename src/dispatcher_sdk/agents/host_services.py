"""Dual-mode Host Services: single-DB KnowledgeStore, HostToolGateway (in-process + MCP HTTP), and MeteredProxy."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import inspect
import json
from pathlib import Path
import re
import secrets
import threading
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from ._knowledge import KnowledgeConflictError, KnowledgePermissionError, KnowledgeStore, ScopedKnowledge
from .files import FileTools

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


_LOOPBACK_OPENER = build_opener(ProxyHandler({}), _NoRedirectHandler())
_EXTERNAL_OPENER = build_opener(_NoRedirectHandler())


class _DaemonThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class HostToolGateway:
    """Dual-mode SDK tool gateway: direct in-process calls AND authenticated loopback MCP HTTP."""

    def __init__(
        self,
        *,
        invocation_id: str,
        agent: str,
        run_id: str,
        file_tools: FileTools | None,
        scoped_knowledge: ScopedKnowledge | None,
        declared_artifacts: Mapping[str, Any],
        on_publish_artifact: Callable[[str, Any], dict[str, Any]],
        on_agent_call: Callable[[str, Any, str | None, float | None], Any] | None = None,
        on_agent_send: Callable[[str, Any, str | None], str] | None = None,
        on_agent_wait: Callable[[str, float | None], Any] | None = None,
        on_agent_cancel: Callable[[str], dict[str, Any]] | None = None,
        context_payload: dict[str, Any] | None = None,
        custom_tools: Mapping[str, Mapping[str, Any]] | None = None,
        active_check: Callable[[], bool] = lambda: True,
    ) -> None:
        self.invocation_id = invocation_id
        self.agent = agent
        self.run_id = run_id
        self.file_tools = file_tools
        self.scoped_knowledge = scoped_knowledge
        self.declared_artifacts = dict(declared_artifacts)
        self._on_publish_artifact = on_publish_artifact
        self._on_agent_call = on_agent_call
        self._on_agent_send = on_agent_send
        self._on_agent_wait = on_agent_wait
        self._on_agent_cancel = on_agent_cancel
        self._context_payload = dict(context_payload or {})
        self._custom_tools: dict[str, dict[str, Any]] = {
            str(k): dict(v) for k, v in (custom_tools or {}).items()
        }
        self._active_check = active_check
        self._token = secrets.token_urlsafe(32)
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def token(self) -> str:
        return self._token

    @property
    def endpoint(self) -> str | None:
        if self._server is None:
            return None
        host_raw, port = self._server.server_address[:2]
        host = host_raw.decode("ascii") if isinstance(host_raw, bytes) else host_raw
        return f"http://{host}:{port}"

    def start_http(self) -> str:
        if self._server is not None:
            assert self.endpoint is not None
            return self.endpoint
        gateway = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, _fmt: str, *_args: Any) -> None:
                return

            def do_POST(self) -> None:
                auth = self.headers.get("Authorization", "")
                if auth != f"Bearer {gateway._token}":
                    self._reply(401, {"isError": True, "error": "unauthorized"})
                    return
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    body = json.loads(self.rfile.read(min(length, 4 * 1024 * 1024)).decode("utf-8"))
                    name = str(body.get("name") or "")
                    arguments = body.get("arguments") or {}
                    res = gateway.call_tool(name, arguments)
                    self._reply(200, {"content": [{"type": "text", "text": json.dumps(res.get("value", res))}], **res})
                except Exception as exc:
                    self._reply(200, {"isError": True, "error": str(exc)})

            def _reply(self, code: int, doc: dict[str, Any]) -> None:
                raw = json.dumps(doc, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self._server = _DaemonThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        assert self.endpoint is not None
        return self.endpoint

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def call_tool(self, name: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
        if not self._active_check():
            return {"isError": True, "error": "invocation is no longer active"}
        try:
            if name == "file_read":
                if self.file_tools is None:
                    raise PermissionError("file tools are unavailable")
                raw_offset = arguments.get("offset")
                raw_limit = arguments.get("limit")
                text, meta = self.file_tools.read_bounded(
                    str(arguments["path"]),
                    offset=raw_offset,
                    limit=raw_limit,
                )
                if meta.get("truncated") or raw_offset is not None or raw_limit is not None:
                    return {"isError": False, "value": text, **meta}
                return {"isError": False, "value": text}
            if name == "file_list":
                if self.file_tools is None:
                    raise PermissionError("file tools are unavailable")
                return {"isError": False, "value": self.file_tools.list(str(arguments.get("path", ".")))}
            if name == "file_write":
                if self.file_tools is None:
                    raise PermissionError("file tools are unavailable")
                res = self.file_tools.write(str(arguments["path"]), str(arguments["content"]))
                return {"isError": False, "value": res}
            if name == "file_delete":
                if self.file_tools is None:
                    raise PermissionError("file tools are unavailable")
                res = self.file_tools.delete(str(arguments["path"]))
                return {"isError": False, "value": res}
            if name == "artifact_publish":
                art_name = str(arguments["name"])
                if art_name not in self.declared_artifacts:
                    raise PermissionError(f"undeclared artifact {art_name!r}")
                info = self._on_publish_artifact(art_name, arguments["value"])
                return {"isError": False, "value": info}
            if name == "agent_call":
                if self._on_agent_call is None:
                    raise PermissionError("agent_call is unavailable")
                out = self._on_agent_call(
                    str(arguments["agent"]),
                    arguments.get("input"),
                    arguments.get("request_id"),
                    arguments.get("timeout_seconds"),
                )
                return {"isError": False, "value": out}
            if name == "agent_send":
                if self._on_agent_send is None:
                    raise PermissionError("agent_send is unavailable")
                inv_id = self._on_agent_send(str(arguments["agent"]), arguments.get("input"), arguments.get("request_id"))
                return {"isError": False, "value": {"invocation_id": inv_id}}
            if name == "agent_wait":
                if self._on_agent_wait is None:
                    raise PermissionError("agent_wait is unavailable")
                out = self._on_agent_wait(str(arguments["invocation_id"]), arguments.get("timeout_seconds"))
                return {"isError": False, "value": out}
            if name == "agent_cancel":
                if self._on_agent_cancel is None:
                    raise PermissionError("agent_cancel is unavailable")
                out = self._on_agent_cancel(str(arguments["invocation_id"]))
                return {"isError": False, "value": out}
            if name == "agent_context":
                if arguments:
                    raise ValueError("agent_context accepts no arguments")
                return {"isError": False, "value": dict(self._context_payload)}
            if name == "knowledge_read":
                if self.scoped_knowledge is None:
                    raise KnowledgePermissionError("knowledge access is not configured")
                return {
                    "isError": False,
                    "value": self.scoped_knowledge.read(str(arguments["name"]), arguments.get("version")),
                }
            if name == "knowledge_commit":
                if self.scoped_knowledge is None:
                    raise KnowledgePermissionError("knowledge access is not configured")
                return {
                    "isError": False,
                    "value": self.scoped_knowledge.commit(
                        str(arguments["name"]),
                        arguments.get("value"),
                        arguments.get("expected_version"),
                    ),
                }
            if name in self._custom_tools:
                handler = self._custom_tools[name].get("handler")
                if not callable(handler):
                    raise PermissionError(f"custom tool {name!r} has no callable handler")
                pos_count = sum(
                    1
                    for p in inspect.signature(handler).parameters.values()
                    if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
                )
                has_varargs = any(
                    p.kind == inspect.Parameter.VAR_POSITIONAL
                    for p in inspect.signature(handler).parameters.values()
                )
                if has_varargs or pos_count >= 2:
                    raw_res = handler(dict(arguments), dict(self._context_payload))
                else:
                    raw_res = handler(dict(arguments))
                if isinstance(raw_res, Mapping):
                    out_doc = dict(raw_res)
                    out_doc.setdefault("isError", False)
                    out_doc.setdefault("value", dict(raw_res))
                    return out_doc
                return {"isError": False, "value": raw_res}
            if name == "submit_decision":
                action = str(arguments.get("action") or "").strip()
                if action not in {"ok", "rework", "retry", "wait", "waive", "escalate", "abort"}:
                    raise ValueError(f"unsupported decision action {action!r}")
                wait_key = arguments.get("wait_key")
                if action == "wait" and (not isinstance(wait_key, str) or not wait_key.strip()):
                    raise ValueError("wait decision requires a non-empty wait_key")
                if (action == "wait" and self._context_payload.get("kind") == "periodic"
                        and wait_key not in self._context_payload.get("allowed_wait_keys", ())):
                    raise ValueError("periodic wait_key must be declared in allowed_wait_keys; submit action='ok' to continue")
                raw_targets = arguments.get("targets")
                clean_targets: list[str] | None = None
                if raw_targets is not None:
                    if not isinstance(raw_targets, (list, tuple)):
                        raise ValueError("submit_decision 'targets' must be a list of non-empty strings")
                    clean_targets = []
                    for raw_target in raw_targets:
                        if not isinstance(raw_target, str) or not raw_target.strip():
                            raise ValueError("submit_decision 'targets' elements must be non-empty strings")
                        clean_targets.append(raw_target.strip())
                target_val = arguments.get("target")
                if (target_val is None or (isinstance(target_val, str) and not target_val.strip())) and clean_targets:
                    target_val = clean_targets[0]
                dec: dict[str, Any] = {
                    "action": action,
                    "target": target_val,
                    "instructions": arguments.get("instructions"),
                    "wait_key": wait_key,
                    "fallback_data": arguments.get("fallback_data"),
                    "report": arguments.get("report"),
                    "reason": arguments.get("reason"),
                    "progress_metric": arguments.get("progress_metric"),
                    "data": arguments.get("data"),
                }
                if clean_targets is not None:
                    dec["targets"] = clean_targets
                return {"isError": False, "decision": dec, "value": dec}
            return {"isError": True, "error": f"unknown tool {name!r}"}
        except Exception as exc:
            return {"isError": True, "error": f"{type(exc).__name__}: {exc}"}


class MeteredModelProxy:
    """Loopback HTTP reverse proxy injecting host LLM credentials while metering child CLI turns."""

    def __init__(
        self,
        *,
        upstream_base_url: str,
        api_key: str | None = None,
        on_turn: Callable[[], None] | None = None,
        active_check: Callable[[], bool] | None = None,
    ) -> None:
        parsed_up = urlsplit(upstream_base_url)
        if parsed_up.scheme not in ("http", "https") or not parsed_up.hostname:
            raise ValueError(f"invalid upstream_base_url: {upstream_base_url!r}")
        if parsed_up.username is not None or parsed_up.password is not None or parsed_up.query or parsed_up.fragment:
            raise ValueError(f"upstream_base_url cannot include credentials, query, or fragment: {upstream_base_url!r}")
        self._up_scheme = parsed_up.scheme
        self._up_netloc = parsed_up.netloc
        self._up_hostname = parsed_up.hostname
        self._up_port = parsed_up.port
        self._up_base_path = parsed_up.path.rstrip("/")
        self.upstream_base_url = urlunsplit((self._up_scheme, self._up_netloc, self._up_base_path, "", ""))
        self._is_loopback = parsed_up.hostname in _LOOPBACK_HOSTS
        self._api_key = api_key
        self._on_turn = on_turn
        self._active_check = active_check
        self._token = secrets.token_urlsafe(24)
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def token(self) -> str:
        return self._token

    @property
    def endpoint(self) -> str | None:
        if self._server is None:
            return None
        host_raw, port = self._server.server_address[:2]
        host = host_raw.decode("ascii") if isinstance(host_raw, bytes) else host_raw
        return f"http://{host}:{port}"

    def start(self) -> str:
        if self._server is not None:
            assert self.endpoint is not None
            return self.endpoint
        proxy = self

        class _ProxyHandler(BaseHTTPRequestHandler):
            def log_message(self, _fmt: str, *_args: Any) -> None:
                return

            def _send_json_error(self, code: int, doc: Mapping[str, Any]) -> None:
                raw = json.dumps(doc, ensure_ascii=False).encode("utf-8")
                try:
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    self.wfile.flush()
                except OSError:
                    return

            def _forward(self, *, method: str, meter_turn: bool) -> None:
                raw_target = self.path
                raw_line = getattr(self, "raw_requestline", b"")
                if isinstance(raw_line, (bytes, bytearray)) and raw_line:
                    parts = raw_line.decode("iso-8859-1", errors="replace").strip().split()
                    if len(parts) >= 2:
                        raw_target = parts[1]
                if (
                    not raw_target.startswith("/")
                    or raw_target.startswith(("//", "/\\"))
                    or "\\" in raw_target
                    or "#" in raw_target
                    or any(ord(c) <= 0x20 or ord(c) == 0x7F for c in raw_target)
                ):
                    self.close_connection = True
                    self._send_json_error(400, {"error": "invalid request target", "code": "invalid_request"})
                    return
                req_parts = urlsplit(raw_target)
                if (
                    req_parts.scheme
                    or req_parts.netloc
                    or req_parts.fragment
                    or ".." in req_parts.path.split("/")
                    or ".." in unquote(req_parts.path).replace("\\", "/").split("/")
                ):
                    self.close_connection = True
                    self._send_json_error(400, {"error": "invalid request target", "code": "invalid_request"})
                    return
                target_url = urlunsplit(
                    (proxy._up_scheme, proxy._up_netloc, f"{proxy._up_base_path}{req_parts.path}", req_parts.query, "")
                )
                chk = urlsplit(target_url)
                if (chk.scheme, chk.hostname, chk.port) != (proxy._up_scheme, proxy._up_hostname, proxy._up_port):
                    self.close_connection = True
                    self._send_json_error(400, {"error": "invalid request target", "code": "invalid_request"})
                    return
                auth_hdr = self.headers.get("Authorization", "")
                x_key = self.headers.get("x-api-key", "")
                x_tok = self.headers.get("X-Dispatcher-Proxy-Token", "")
                exp_bearer = f"Bearer {proxy._token}"
                if not (
                    hmac.compare_digest(auth_hdr, exp_bearer)
                    or hmac.compare_digest(x_key, proxy._token)
                    or hmac.compare_digest(x_tok, proxy._token)
                ):
                    self._send_json_error(401, {"error": "unauthorized", "code": "unauthorized"})
                    return

                if proxy._active_check is not None and not proxy._active_check():
                    self._send_json_error(403, {"error": "invocation is no longer active", "code": "invocation_cancelled"})
                    return
                body: bytes | None = None
                if method == "POST":
                    try:
                        length = int(self.headers.get("Content-Length", "0"))
                    except ValueError:
                        self._send_json_error(400, {"error": "invalid Content-Length", "code": "invalid_request"})
                        return
                    if length < 0:
                        self._send_json_error(400, {"error": "negative Content-Length", "code": "invalid_request"})
                        return
                    if length > 8 * 1024 * 1024:
                        self._send_json_error(413, {"error": "request body exceeds 8MB limit", "code": "payload_too_large"})
                        return
                    body = self.rfile.read(length) if length > 0 else b""
                if meter_turn and proxy._on_turn is not None:
                    try:
                        proxy._on_turn()
                    except Exception as exc:
                        err_code = getattr(exc, "code", type(exc).__name__)
                        status = 429 if str(err_code).startswith("budget") or type(exc).__name__ == "BudgetError" else 403
                        self._send_json_error(status, {"error": str(exc), "code": err_code})
                        return

                headers: dict[str, str] = {}
                for h_name in ("Content-Type", "Accept", "anthropic-version", "anthropic-beta"):
                    h_val = self.headers.get(h_name)
                    if h_val:
                        headers[h_name] = h_val
                if method == "POST" and "Content-Type" not in headers:
                    headers["Content-Type"] = "application/json"
                if proxy._api_key:
                    headers["Authorization"] = f"Bearer {proxy._api_key}"
                    headers["x-api-key"] = proxy._api_key
                else:
                    for auth_hdr_name in ("Authorization", "x-api-key"):
                        auth_val = self.headers.get(auth_hdr_name)
                        if auth_val and not hmac.compare_digest(auth_val, exp_bearer) and not hmac.compare_digest(auth_val, proxy._token):
                            headers[auth_hdr_name] = auth_val

                req = Request(target_url, data=body, headers=headers, method=method)
                opener = _LOOPBACK_OPENER.open if proxy._is_loopback else _EXTERNAL_OPENER.open
                try:
                    with opener(req, timeout=60.0) as resp:
                        ctype = resp.headers.get("Content-Type", "application/json")
                        is_sse = "text/event-stream" in ctype.lower()
                        has_len = resp.headers.get("Content-Length") is not None
                        if is_sse or not has_len:
                            self.send_response(resp.status)
                            self.send_header("Content-Type", ctype)
                            self.send_header("Cache-Control", "no-cache")
                            self.send_header("Connection", "close")
                            self.end_headers()
                            self.close_connection = True
                            try:
                                while True:
                                    chunk = resp.readline() if is_sse else resp.read(8192)
                                    if not chunk:
                                        break
                                    self.wfile.write(chunk)
                                    self.wfile.flush()
                            except OSError:
                                return
                        else:
                            resp_bytes = resp.read()
                            self.send_response(resp.status)
                            self.send_header("Content-Type", ctype)
                            self.send_header("Content-Length", str(len(resp_bytes)))
                            self.end_headers()
                            try:
                                self.wfile.write(resp_bytes)
                                self.wfile.flush()
                            except OSError:
                                return
                except HTTPError as exc:
                    try:
                        try:
                            err_bytes = exc.read()
                        except Exception:
                            err_bytes = str(exc).encode("utf-8")
                        ctype = exc.headers.get("Content-Type", "application/json") if exc.headers else "application/json"
                        try:
                            self.send_response(exc.code)
                            self.send_header("Content-Type", ctype)
                            self.send_header("Content-Length", str(len(err_bytes)))
                            self.end_headers()
                            if err_bytes:
                                self.wfile.write(err_bytes)
                                self.wfile.flush()
                        except OSError:
                            return
                    finally:
                        exc.close()
                except (URLError, OSError) as exc:
                    self._send_json_error(502, {"error": str(exc), "code": "proxy_upstream_error"})

            def do_POST(self) -> None:
                self._forward(method="POST", meter_turn=True)

            def do_GET(self) -> None:
                self._forward(method="GET", meter_turn=False)

        self._server = _DaemonThreadingHTTPServer(("127.0.0.1", 0), _ProxyHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        assert self.endpoint is not None
        return self.endpoint

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None


_OUT_FILE_KEY = "_sdk_output_file"
_OUT_OFFLOAD_KEY = "_sdk_offloaded"
_OUT_LITERAL_KEY = "_sdk_literal_output"


def pack_invocation_output(state_dir: Path, invocation_id: str, output: Any, *, threshold: int = 12_288) -> str:
    """Serialize invocation output inline (escaping sentinel keys) or offload to state_dir/outputs."""
    raw = json.dumps(output, ensure_ascii=False)
    raw_bytes = raw.encode("utf-8")
    if len(raw_bytes) <= threshold:
        if isinstance(output, Mapping) and (_OUT_FILE_KEY in output or _OUT_LITERAL_KEY in output):
            escaped = json.dumps({_OUT_LITERAL_KEY: output}, ensure_ascii=False)
            if len(escaped.encode("utf-8")) <= threshold:
                return escaped
        else:
            return raw
    out_dir = Path(state_dir).resolve() / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", invocation_id)
    out_file = out_dir / f"{safe_id}.output.json"
    out_file.write_text(raw, encoding="utf-8")
    return json.dumps({_OUT_FILE_KEY: str(out_file), "bytes": len(raw_bytes), _OUT_OFFLOAD_KEY: True}, ensure_ascii=False)


def unpack_invocation_output(
    raw_json: str, *, state_dir: Path | None = None, invocation_id: str | None = None
) -> Any:
    """Decode invocation output JSON, unescaping literal payloads and validating confined offloaded files."""
    val = json.loads(raw_json)
    if isinstance(val, dict) and set(val.keys()) == {_OUT_LITERAL_KEY}:
        return val[_OUT_LITERAL_KEY]
    if (
        isinstance(val, dict)
        and val.get(_OUT_OFFLOAD_KEY) is True
        and _OUT_FILE_KEY in val
        and set(val.keys()) <= {_OUT_FILE_KEY, "bytes", _OUT_OFFLOAD_KEY}
    ):
        p = Path(str(val[_OUT_FILE_KEY]))
        if p.is_symlink() or not p.is_file():
            return val
        if state_dir is not None:
            out_root = Path(state_dir).resolve() / "outputs"
            if out_root.is_symlink() or p.resolve().parent != out_root:
                return val
            if invocation_id is not None:
                safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", invocation_id)
                if p.name != f"{safe_id}.output.json":
                    return val
        elif p.parent.name != "outputs" or not p.name.endswith(".output.json"):
            return val
        return json.loads(p.read_text(encoding="utf-8"))
    return val


__all__ = [
    "HostToolGateway",
    "KnowledgeConflictError",
    "KnowledgePermissionError",
    "KnowledgeStore",
    "MeteredModelProxy",
    "ScopedKnowledge",
    "pack_invocation_output",
    "unpack_invocation_output",
]

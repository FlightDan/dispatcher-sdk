"""Host port and EphemeralWorkspaceAdapter bridging WorkflowEngine Triad contracts to runtime adapters."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
import os
from pathlib import Path
import threading
import time
from typing import Any, cast
from urllib.parse import quote

from ..agents.bash_harness import commit_invocation_session, reset_session_messages, rollback_invocation_session
from ..agents.files import FileTools
from ..agents.host_services import HostToolGateway, MeteredModelProxy, ScopedKnowledge
from ..agents.ports import RuntimeCapabilities, RuntimeRequest, RuntimeResult
from ..core.errors import AdapterError, RecoveryRequiredError
from ..core.machines import MonotonicFence
from ..core.db import DatabaseManager
from ..recovery import Reconciler
from ..agents import _native_receipts
from ..core.process_guard import ExecResult, run_supervised_subprocess
from ..workspace.blobs import BlobStore
from ..workspace.git_store import BuildCacheMount, GitStore
from .contracts import ArtifactDecl, ArtifactHandle, UndeclaredArtifactError
from .store import _json_dumps


def settlement_path(sdk_dir: Path, invocation_id: str) -> Path:
    # Preserve existing POSIX settlement files. Windows forbids ":" in a filename.
    filename = invocation_id.replace("/", "_") if os.name != "nt" else quote(invocation_id, safe="")
    return sdk_dir / "settlements" / f"{filename}.json"


class _MinimalKnowledge:
    def read(self, scope: str, key: str) -> Any:
        return None

    def write(self, scope: str, key: str, value: Any) -> None:
        return None

    def list(self, scope: str) -> list[str]:
        return []


class DirectWorkflowHostPort:
    """Lightweight upward HostExecutionPort used when WorkflowEngine drives a direct RuntimeAdapter."""

    def __init__(
        self,
        *,
        invocation_id: str,
        db: DatabaseManager,
        attempt: int,
        reconciler: Reconciler | None,
        agent: str,
        run_id: str,
        workspace: Path,
        deadline: float,
        declared_artifacts: Mapping[str, Any] | None = None,
        decision_context: Mapping[str, Any] | None = None,
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        self._invocation_id = invocation_id
        self._agent = agent
        self._run_id = run_id
        self._workspace = workspace
        self._deadline = deadline
        self._cancel_check = cancel_check
        self._bound_session_id: str | None = None
        self.telemetry: list[dict[str, Any]] = []
        self.published_artifacts: dict[str, Any] = {}
        self.turns_charged: int = 0
        self._proxy: MeteredModelProxy | None = None
        self._proxies: list[MeteredModelProxy] = []
        ft = FileTools(workspace, {"mode": "tools", "read": ["."], "write": ["."]}) if FileTools._supported() else None
        self._gateway = HostToolGateway(
            invocation_id=invocation_id,
            agent=agent,
            run_id=run_id,
            file_tools=ft,
            scoped_knowledge=ScopedKnowledge(cast(Any, _MinimalKnowledge()), {"read": [], "write": []}, lambda: True),
            declared_artifacts=declared_artifacts or {},
            on_publish_artifact=self._record_artifact,
            on_agent_call=None,
            on_agent_send=None,
            on_agent_wait=None,
            context_payload={
                **(decision_context or {}),
                "invocation_id": invocation_id,
                "agent": agent,
                "run_id": run_id,
                "workspace": str(workspace),
            },
            active_check=lambda: not self.cancelled(),
        )
        self._db = db
        self._fence = MonotonicFence(invocation_id, attempt, attempt)
        self.native_replayed = False
        self._reconciler = reconciler
        self.last_reap_state: str = "not_spawned"
        self._receipt_dir = db.target.state_dir / "receipts"

    def start_http(self) -> str:
        return self._gateway.start_http()

    def close(self) -> None:
        for proxy in self._proxies:
            proxy.close()
        self._proxies.clear()
        self._proxy = None
        self._gateway.close()

    def _record_artifact(self, name: str, val: Any) -> dict[str, Any]:
        self.published_artifacts[name] = val
        return {"published": name}

    @property
    def tool_endpoint(self) -> str | None:
        return self._gateway.endpoint

    @property
    def tool_token(self) -> str | None:
        return self._gateway.token

    @property
    def proxy_endpoint(self) -> str | None:
        return None if self._proxy is None else self._proxy.endpoint

    @property
    def proxy_token(self) -> str | None:
        return None if self._proxy is None else self._proxy.token

    def cancelled(self) -> bool:
        return time.time() >= self._deadline or bool(self._cancel_check is not None and self._cancel_check())

    def charge_turn(
        self,
        *,
        tokens: int = 0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_creation_input_tokens: int = 0,
        cache_read_input_tokens: int = 0,
        reasoning_tokens: int = 0,
    ) -> None:
        self.turns_charged += 1

    def open_llm_proxy(self, upstream_base_url: str, *, api_key: str | None = None) -> str:
        proxy = MeteredModelProxy(
            upstream_base_url=upstream_base_url,
            api_key=api_key,
            on_turn=self.charge_turn,
            active_check=lambda: not self.cancelled(),
        )
        endpoint = proxy.start()
        self._proxy = proxy
        self._proxies.append(proxy)
        return endpoint

    def bind_session(self, session_id: str) -> None:
        self._bound_session_id = session_id

    def resource_meter(self, *, context_tokens: int | None = None, context_limit: int | None = None) -> str:
        rem = max(0, int(self._deadline - time.time()))
        return f"[Workflow Budget] rem_s={rem}"

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return self._gateway.call_tool(name, arguments)

    def record_reap_state(self, state: str) -> None:
        if self.last_reap_state not in ("not_spawned", "reaped"):
            return
        self.last_reap_state = state

    def exec_supervised(
        self,
        cmd: str | Sequence[str],
        *,
        cwd: Path | None = None,
        timeout: float | None = None,
        env: Mapping[str, str] | None = None,
        shell: bool = False,
    ) -> ExecResult:
        rem = max(0.05, self._deadline - time.time())
        eff = rem if timeout is None else min(float(timeout), rem)
        work = (cwd or self._workspace).resolve()
        if not work.is_relative_to(self._workspace.resolve()):
            raise AdapterError("command cwd escapes workspace", code="boundary_violation")
        res = run_supervised_subprocess(
            cmd, cwd=work, timeout_seconds=eff, env=env, shell=shell, cancel_check=self.cancelled,
            receipt_dir=self._receipt_dir,
        )
        self.record_reap_state(res.reap_state)
        return res

    def prepare_native(self, step_key: str = "native_exec") -> dict[str, Any]:
        key = f"{self._invocation_id}:{step_key}"
        _native_receipts.quarantine_legacy_direct(self._db, key, self._invocation_id, step_key, self._fence.attempt)
        return {
            "intent_key": key,
            "invocation_id": self._invocation_id,
            "attempt": self._fence.attempt,
            "fence": {"invocation_id": self._invocation_id, "attempt": self._fence.attempt, "fence": self._fence.fence},
            "receipt_dir": str(self._receipt_dir),
            "step_key": step_key,
        }

    def replay_native(self, intent_key: str) -> RuntimeResult | None:
        record = self._db.get_intent(intent_key)
        if record is not None and record.state == "performing" and record.attempt <= self._fence.attempt:
            with self._db.begin() as conn:
                current = self._db._select_intent_for_update(conn, intent_key)
                if current and (current["attempt"], current["fence"], current["state"]) == (record.attempt, record.fence, "performing"):
                    self._db.recover_intent(conn, current)
        result = _native_receipts.replay_native(self._db, intent_key, self._run_id, self._reconciler, self.published_artifacts)
        self.native_replayed = result is not None
        return result

    def authorize_native(self, intent_key: str) -> None:
        step = intent_key.removeprefix(self._invocation_id + ":")
        prior = self._db.get_intent(intent_key)
        if prior and prior.state in ("not_launched", "retry_authorized") and prior.invocation_id == self._invocation_id:
            self._fence = MonotonicFence(self._invocation_id, self._fence.attempt, max(self._fence.fence, prior.fence))
        record = self._db.begin_intent(intent_key=intent_key, fence=self._fence, step_key=step)
        if record.state == "completed":
            raise RecoveryRequiredError("native operation has already completed", intent_key=intent_key)

    def abort_native_prelaunch(self, intent_key: str, *, prelaunch_proven: bool = True) -> None:
        self._db.abort_intent_prelaunch(intent_key, fence=self._fence, prelaunch_proven=prelaunch_proven)

    def complete_native(self, intent_key: str, result: Any = None) -> None:
        receipt = _native_receipts.encode(self._db.target.state_dir, result, artifacts=self.published_artifacts)
        self._db.commit_intent(intent_key, fence=self._fence, result=receipt)

    def emit_telemetry(self, phase: str, details: dict[str, Any] | None = None) -> None:
        self.telemetry.append({"phase": phase, "details": dict(details or {}), "ts": time.time()})


class EphemeralWorkspaceAdapter:
    """Adapter decorator handling ephemeral Git checkout, build-cache mounts, artifact harvest, and wipe."""

    def __init__(self, adapter: Any) -> None:
        self.adapter = adapter
        self._lock = threading.RLock()
        self._settlements: dict[str, dict[str, Any]] = {}

    def capabilities(self) -> RuntimeCapabilities:
        return self.adapter.capabilities()

    def preflight(self, spec: Any, *, role: str, env: Mapping[str, str] | None = None) -> list[Any]:
        return self.adapter.preflight(spec, role=role, env=env)

    def read_settlement(self, invocation_id: str, sdk_dir: Path) -> dict[str, Any]:
        with self._lock:
            cached = self._settlements.get(invocation_id)
        if cached is not None:
            return dict(cached)
        settle_file = settlement_path(sdk_dir, invocation_id)
        if settle_file.is_file():
            return dict(json.loads(settle_file.read_text(encoding="utf-8")))
        return {"artifacts": {}, "git_commit": None, "session_id": None}

    def delete_settlement(self, invocation_id: str, sdk_dir: Path) -> None:
        with self._lock:
            self._settlements.pop(invocation_id, None)
        settlement_path(sdk_dir, invocation_id).unlink(missing_ok=True)

    def consume_settlement(self, invocation_id: str, sdk_dir: Path) -> dict[str, Any]:
        data = self.read_settlement(invocation_id, sdk_dir)
        self.delete_settlement(invocation_id, sdk_dir)
        return data

    def execute(self, request: RuntimeRequest, host_port: Any) -> RuntimeResult:
        raw_input = request.input
        raw_ephem = request.metadata.get("_sdk_internal_ephemeral") if isinstance(request.metadata, Mapping) else None
        ephem: dict[str, Any] | None = dict(raw_ephem) if isinstance(raw_ephem, Mapping) else None
        if ephem is None:
            return self.adapter.execute(request, host_port)
        clean_input = (
            raw_input["_value"]
            if isinstance(raw_input, Mapping) and set(raw_input) == {"_value"}
            else raw_input
        )

        blob_store = BlobStore(Path(ephem["blob_dir"]), publication_owner=ephem.get("blob_publication"))
        git_store = GitStore(Path(ephem["git_dir"]))
        sdk_root = Path(ephem["blob_dir"]).parent
        decls = ArtifactDecl.normalize_map(ephem.get("declared_artifacts"))
        to_materialize = {
            name: (ArtifactHandle.from_dict(item["handle"], blob_store=blob_store), str(item["dest"]))
            for name, item in (ephem.get("input_artifacts") or {}).items()
        }
        cache_mounts = [
            BuildCacheMount(
                source_dir=Path(cm["source_dir"]),
                target_rel=str(cm["target_rel"]),
                read_only=bool(cm.get("read_only", True)),
                strategy=cm.get("strategy", "copy"),
            )
            for cm in (ephem.get("cache_mounts") or ())
        ]
        preserve_ws_id = isinstance(request.config, Mapping) and (
            (request.config.get("workspace") or {}).get("mode") in ("persistent", "shared")
        )
        cache_rels = [m.target_rel for m in cache_mounts]
        with self._lock:
            prior_settlement = self._settlements.get(request.invocation_id)
        prior_gc = (prior_settlement or {}).get("git_commit")
        effective_base = prior_gc.get("head_sha") if isinstance(prior_gc, Mapping) else ephem.get("base_sha")

        base_sha, input_hashes = git_store.checkout_workspace(
            request.workspace,
            effective_base,
            artifacts_to_materialize=to_materialize,
            blob_store=blob_store,
            cache_mounts=cache_mounts,
            preserve_workspace_id=preserve_ws_id,
        )

        effective_session = request.session_id
        if effective_session is None and ephem.get("session_mode") == "keyed":
            effective_session = ephem.get("resume_session_id")

        clean_cfg = dict(request.config) if isinstance(request.config, Mapping) else {}
        if ephem.get("declared_artifacts"):
            out_cfg = dict(clean_cfg.get("output") or {})
            out_cfg["declared"] = {**(out_cfg.get("declared") or {}), **dict(ephem["declared_artifacts"])}
            clean_cfg["output"] = out_cfg
        if "writable_paths" in ephem:
            clean_cfg["writable_paths"] = ephem["writable_paths"]
        if "forbidden_paths" in ephem:
            clean_cfg["forbidden_paths"] = ephem["forbidden_paths"]

        clean_meta = {
            k: v for k, v in request.metadata.items() if k != "_sdk_internal_ephemeral"
        }
        clean_request = RuntimeRequest(
            invocation_id=request.invocation_id,
            agent=request.agent,
            config=clean_cfg,
            prompt=request.prompt,
            input=clean_input,
            workspace=request.workspace,
            state_dir=request.state_dir,
            session_id=effective_session,
            deadline=request.deadline,
            metadata=clean_meta,
        )
        app_db = getattr(getattr(host_port, "_app", None), "db", None)
        try:
            if (
                app_db is not None
                and effective_session
                and ephem.get("session_mode") == "keyed"
                and ephem.get("resume_session_id") is None
                and int(request.metadata.get("goal_round", 0)) == 0
            ):
                reset_session_messages(app_db, session_id=effective_session)
            result = self.adapter.execute(clean_request, host_port)
            if getattr(host_port, "native_replayed", False) is True and (decls or ephem.get("produces_git_commit")):
                prior = settlement_path(sdk_root, request.invocation_id)
                if prior.is_file():
                    durable = json.loads(prior.read_bytes())
                    if durable.get("goal_round", 0) == int(request.metadata.get("goal_round", 0)):
                        return result
                raise RecoveryRequiredError("native action completed but its workspace settlement is unavailable",
                                            intent_key=request.invocation_id)
            published_raw = getattr(host_port, "published_artifacts", None) or {}
            published_handles: dict[str, ArtifactHandle] = {}
            for art_name, art_val in published_raw.items():
                if art_name not in decls:
                    raise UndeclaredArtifactError(f"cannot publish undeclared artifact {art_name!r}")
                decl = decls[art_name]
                if isinstance(art_val, (bytes, bytearray)):
                    published_handles[art_name] = blob_store.put_bytes(
                        bytes(art_val), name=art_name, media_type=decl.media_type, source_path=decl.path, kind=decl.kind
                    )
                elif isinstance(art_val, str):
                    published_handles[art_name] = blob_store.put_text(
                        art_val,
                        name=art_name,
                        media_type=decl.media_type or "text/plain; charset=utf-8",
                        source_path=decl.path,
                    )
                else:
                    published_handles[art_name] = blob_store.put_json(art_val, name=art_name, source_path=decl.path)

            rem_decls = {k: d for k, d in decls.items() if k not in published_handles}
            pub_ignored = [decls[k].path for k in published_handles if decls[k].path]
            eff_ignored = [*(ephem.get("ignored_paths") or ()), *pub_ignored]
            harvested, git_ref = git_store.harvest_and_commit(
                request.workspace,
                base_sha,
                ticket_id=f"{ephem['ticket_id']}/{request.invocation_id}",
                rev=int(ephem["rev"]),
                run_id=ephem.get("run_id"),
                declared_artifacts=rem_decls,
                blob_store=blob_store,
                produces_git_commit=bool(ephem.get("produces_git_commit", False)),
                writable_paths=ephem.get("writable_paths"),
                forbidden_paths=ephem.get("forbidden_paths"),
                ignored_paths=eff_ignored,
                input_artifact_hashes=input_hashes,
                cache_mount_rels=cache_rels,
                message=f"sdk: settle {ephem['ticket_id']} v{int(ephem['rev'])}",
                keep_empty_ws_dir=True,
                preserve_workspace_id=preserve_ws_id,
            )
            all_arts = {**((prior_settlement or {}).get("artifacts") or {}), **{k: v.to_dict() for k, v in harvested.items()}, **{k: v.to_dict() for k, v in published_handles.items()}}
            settlement_payload = {
                "goal_round": int(request.metadata.get("goal_round", 0)),
                "artifacts": all_arts,
                "git_commit": prior_gc if git_ref is None else git_ref.to_dict(),
                "session_id": result.session_id or effective_session,
            }
            with self._lock:
                self._settlements[request.invocation_id] = settlement_payload
                settle_dir = sdk_root / "settlements"
                settle_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
                settle_file = settlement_path(sdk_root, request.invocation_id)
                settle_tmp = settle_dir / f".{settle_file.stem}.tmp"
                settle_tmp.write_text(_json_dumps(settlement_payload), encoding="utf-8")
                settle_tmp.replace(settle_file)
            commit_invocation_session(app_db, session_id=effective_session, invocation_id=request.invocation_id)
            return result
        except BaseException:
            git_store.wipe_workspace(
                request.workspace,
                cache_mount_rels=cache_rels,
                keep_empty_dir=True,
                preserve_workspace_id=preserve_ws_id,
            )
            try:
                rollback_invocation_session(app_db, session_id=effective_session, invocation_id=request.invocation_id)
            except Exception:
                pass
            raise


__all__ = ["DirectWorkflowHostPort", "EphemeralWorkspaceAdapter"]

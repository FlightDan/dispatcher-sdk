"""One live SDK controller owns a finite Agent request chain.

Logical callers and the Kernel parent are distinct. Every dispatched model
execution is a child of the controller's actual lease. A model caller's
ordinary effect commit admits an intent; its captured budget narrows the
controller budget. Intent rows and causation labels alone grant no authority.
"""
from __future__ import annotations

import hashlib
import math
import threading
import time

from ..execution_kernel import ExecutionNotFoundError, RetryPolicy
from ..execution_kernel.budget import BudgetEnvelope
from ..execution_kernel.context import HandlerContext, HandlerEffects
from .authority import AdmissionOrigin


_TERMINAL = {"succeeded", "failed", "cancelled", "recovery_required"}
_BUILTIN_EFFECTS_IS_ACTIVE = HandlerEffects.is_active


def _uses_builtin_effects(context) -> bool:
    effects = getattr(context, "effects", None)
    return (
        isinstance(context, HandlerContext)
        and type(effects) is HandlerEffects
        and "is_active" not in vars(effects)
        and "is_cancelled_or_expired_readonly" not in vars(context)
        and getattr(HandlerEffects, "is_active", None) is _BUILTIN_EFFECTS_IS_ACTIVE
        and getattr(type(context), "is_cancelled_or_expired_readonly", None)
        is HandlerContext.is_cancelled_or_expired_readonly
    )


def _poll_active(context, app) -> bool:
    if app._closing.is_set():
        return False
    shared_host = getattr(app, "_shared_runtime_host", None)
    if (
        shared_host is not None
        and getattr(getattr(shared_host, "_stop_event", None), "is_set", lambda: False)()
    ):
        return False
    effects = context.effects
    if _uses_builtin_effects(context):
        return bool(
            effects._is_active()
            and not context.is_cancelled_or_expired_readonly()
            and not app._closing.is_set()
        )
    return bool(effects.is_active() and not app._closing.is_set())


class RunCoordination:
    def __init__(self, app):
        self.app = app
        self._contexts = {}
        self._waiters = {}
        self._lock = threading.RLock()
        self._quiescence = threading.Condition(self._lock)
        self._dispatch_changed = threading.Event()
        self._wait_threads = set()
        self._dispatching = 0
        self._shutdown = False
        self._start_uncertain = False
        self._wait_slots = threading.BoundedSemaphore(64)
        self._enabled_cache = {}
        self._woken_controllers = set()
        from .groups import GroupTools
        self.groups = GroupTools(self)

    def enabled(self, run_id):
        if "plan" not in vars(self.app.store):
            cached = self._enabled_cache.get(run_id)
            if cached is not None:
                return cached
        plan = self.app.store.plan(run_id)
        if plan is None:
            return False
        value = bool(plan["document"].get("coordination") == "children-v1")
        if "plan" not in vars(self.app.store) and len(self._enabled_cache) < 4096:
            self._enabled_cache[run_id] = value
        return value

    def begin_shutdown(self, *, deadline=None):
        """Prevent new dispatch; optionally bound lock acquisition by deadline."""
        if deadline is None:
            self._lock.acquire()
        elif not self._lock.acquire(timeout=max(0, deadline - time.monotonic())):
            return False
        try:
            self._shutdown = True
            self._quiescence.notify_all()
        finally:
            self._lock.release()
        if deadline is not None:
            return True

    def wait_for_quiescence(self, timeout):
        """Wait for submit/start transitions and actual waiter thread exit."""
        deadline = time.monotonic() + max(0, timeout)
        while True:
            if not self._lock.acquire(timeout=max(0, deadline - time.monotonic())):
                return False
            try:
                if not self._shutdown:
                    raise RuntimeError("coordination shutdown has not begun")
                if not self._dispatching:
                    if self._start_uncertain:
                        return False
                    threads = list(self._wait_threads)
                    break
                # Clear while dispatch transitions are excluded so a later
                # completion cannot be missed. Event.wait does not reacquire
                # the coordination lock after its timeout.
                self._dispatch_changed.clear()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
            finally:
                self._lock.release()
            if not self._dispatch_changed.wait(max(0, deadline - time.monotonic())):
                return False
        for thread in threads:
            if thread is threading.current_thread():
                return False
            thread.join(max(0, deadline - time.monotonic()))
            if thread.is_alive():
                return False
        if not self._lock.acquire(timeout=max(0, deadline - time.monotonic())):
            return False
        try:
            self._wait_threads.difference_update(threads)
        finally:
            self._lock.release()
        return True

    def submit_controller(self, root):
        app = self.app
        run_id = root["run_id"]
        saved = app.store.controller(run_id)
        if saved is not None and saved["state"] != "staged":
            if saved["state"] == "submitted" and run_id not in self._woken_controllers:
                self._woken_controllers.add(run_id)
                host_getter = getattr(app, "_runtime_host", None)
                rhost = host_getter() if callable(host_getter) else getattr(app, "host", None)
                if rhost is not None:
                    rhost.wake(run_id)
            return
        if saved is None:
            command = app.runtime.command("agent_controller", execution_id="agent-controller:" + root["invocation_id"],
                idempotency_key="agent-controller:" + root["invocation_id"], correlation_id=run_id,
                payload={"host_key": app.host_key, "run_id": run_id},
                timeout_seconds=max(.001, root["deadline"] - time.time()), deadline_at=root["deadline"],
                retry_policy=RetryPolicy(max_attempts=1))
            saved = app.store.stage_controller(run_id, command.to_dict())
        command_id = "controller:" + root["invocation_id"]
        if app.orchestrator.get_command_receipt(run_id, command_id) is None:
            from ..orchestrator import RevisionConflict
            state = app.orchestrator.get_run(run_id)
            try:
                app.orchestrator.apply_operations(run_id, command_id=command_id,
                    expected_revision=state["revision"], operations=[
                        {"kind": "add_task", "task_id": "controller", "command": saved["command"]},
                        {"kind": "dispatch", "task_id": "controller"}])
            except RevisionConflict:
                return
        app.store.mark_controller_submitted(run_id)
        self._woken_controllers.add(run_id)
        host_getter = getattr(app, "_runtime_host", None)
        rhost = host_getter() if callable(host_getter) else getattr(app, "host", None)
        if rhost is not None:
            rhost.wake(run_id)

    def admission(self, row):
        """Project only an ordinary original-caller admission receipt."""
        value = row["content"].get("origin")
        if value is None:
            return "admitted"
        origin = AdmissionOrigin(**value["identity"], request=value["request"],
                                 response={"invocation_id": row["invocation_id"]})
        try:
            record = self.app.runtime.kernel.get_effect(origin.effect_id)
        except KeyError:
            record = None
        return origin.classify(record)

    def submit(self, row):
        app = self.app
        root = app.store.get(row["root_invocation_id"])
        self.submit_controller(root)
        if row["state"] == "admission_pending":
            verdict = self.admission(row)
            if verdict == "pending":
                return
            if verdict != "admitted":
                app.store.finish(row["invocation_id"], "recovery_required",
                    {"status": "recovery_required", "value": {"failure": {"code": "admission_unknown"}}})
                return
            app.store.admit_node(row["invocation_id"])
            return  # ApplicationBudget admission precedes staging the command.
        if row["state"] == "accepted":
            command = app.runtime.command("agent", execution_id="agent:" + row["invocation_id"],
                idempotency_key="agent:" + row["invocation_id"], correlation_id=row["run_id"],
                causation_id=None if row["parent_invocation_id"] is None else "agent:" + row["parent_invocation_id"],
                payload={"host_key": app.host_key, "invocation_id": row["invocation_id"]},
                timeout_seconds=max(.001, row["deadline"] - time.time()), deadline_at=row["deadline"],
                retry_policy=RetryPolicy(max_attempts=1))
            app.store.stage(row["invocation_id"], command.to_dict(), 0)

    def _wait(self, row, context):
        app = self.app
        try:
            from ..execution_kernel.children import ChildExecutionError
            if _uses_builtin_effects(context) and (not context.effects.is_active() or app._closing.is_set()):
                return
            while _poll_active(context, app):
                try:
                    context.children.wait_for(row["command"]["execution_id"], request_id="wait:" + row["invocation_id"],
                                              timeout_seconds=max(.001, row["deadline"] - time.time()))
                    break
                except ChildExecutionError as exc:
                    if exc.code != "child_capacity_exhausted" or time.time() >= row["deadline"]:
                        raise
                    # Capacity is global and may include unresolved requests
                    # from a prior host. Keep the original child ID/deadline.
                    time.sleep(.05)
        except Exception as exc:
            # The Kernel result remains authoritative, including failures and
            # unknown cleanup. A waiter exception is not a business success.
            try:
                app.store.diagnostic(row["invocation_id"], {"phase": "child_wait", "type": type(exc).__name__})
            except Exception:
                pass
        finally:
            with self._lock:
                self._waiters.pop(row["invocation_id"], None)
                self._wait_slots.release()
            notify = getattr(app, "_notify_invocation_wakeup", None)
            if callable(notify):
                notify()

    def dispatch(self, row, context):
        with self._quiescence:
            if self._shutdown:
                return
            self._dispatching += 1
        try:
            return self._dispatch(row, context)
        finally:
            with self._quiescence:
                self._dispatching -= 1
                self._dispatch_changed.set()
                self._quiescence.notify_all()
            notify = getattr(self.app, "_notify_invocation_wakeup", None)
            if callable(notify):
                notify()

    def _dispatch(self, row, context):
        app = self.app
        row = app.store.get(row["invocation_id"])
        identity = row["invocation_id"]
        if row["state"] != "staged" or row["cancel_requested"]:
            return
        if self.admission(row) != "admitted":
            return
        origin = row["content"].get("origin")
        if origin is not None:
            caller = app.runtime.kernel.get(origin["identity"]["execution_id"])
            # A completed sender may have admitted asynchronous work. Explicit
            # cancellation, replacement or unknown original effects may not.
            if (caller.attempt != origin["identity"]["attempt"] or caller.fence != origin["identity"]["fence"]
                    or caller.state in {"cancelled", "timed_out", "recovery_required", "dead"}):
                app.store.finish(identity, "cancelled", {"status": "cancelled", "value": None})
                return
            envelope = BudgetEnvelope.from_dict(origin["budget_envelope"])
        else:
            envelope = context.budget_envelope
        if time.time() >= row["deadline"]:
            app.store.finish(identity, "failed", {"status": "failed", "value": {"failure": {"code": "deadline_exhausted"}}})
            return
        # A relative timeout is measured again at actual SDK entry. Preserve
        # the frozen absolute cutoff across queueing, adoption and waiter calls.
        envelope = envelope.derive(source="tool", origin_id="agent-invocation:" + identity,
                                   deadline_at=row["deadline"])
        with self._lock:
            if self._shutdown:
                return
            acquired = self._wait_slots.acquire(blocking=False)
            if acquired:
                self._wait_threads = {thread for thread in self._wait_threads if thread.is_alive()}
            if not acquired:
                occupied = set(self._waiters)
                stalled = occupied and occupied <= app._waiting.keys() and identity in app._waiting.values()
                # A caller waiting on an already terminal result is about to
                # resume; it can still release a slot without new dispatch.
                if stalled:
                    stalled = all(app.store.get(app._waiting[item])["state"] not in _TERMINAL for item in occupied)
        if not acquired:
            if stalled:
                # Every SDK child slot is held by a caller suspended on a
                # descendant. Fail one unsubmitted wait edge so a caller can
                # settle and release capacity, rather than waiting for expiry.
                app.store.finish(identity, "failed", {"status": "failed", "value": {
                    "outcome": "failed", "failure": {"code": "agent_capacity_deadlock"}}})
            return  # Retain the unsubmitted intent; do not spawn another waiter.
        start_attempted = False
        slot_released = False
        try:
            import sqlite3
            from .._sqlite_errors import is_sqlite_contention
            from ..execution_kernel import ExecutionCommandV2
            from ..execution_kernel.children import ChildExecutionError
            command = ExecutionCommandV2.from_dict(row["command"])
            try:
                app.runtime.submit_child(command, parent_lease=context.lease, budget_envelope=envelope,
                                         timeout_seconds=min(1, max(.001, row["deadline"] - time.time())))
            except ChildExecutionError as exc:
                if exc.code not in {"child_budget_exhausted", "child_wait_timeout"}:
                    raise
                with self._lock:
                    self._wait_slots.release()
                    slot_released = True
                app.store.finish(identity, "failed", {"status": "failed", "value": {"failure": {"code": "deadline_exhausted"}}})
                return
            except (TimeoutError, sqlite3.OperationalError) as exc:
                if not (isinstance(exc, TimeoutError) or is_sqlite_contention(exc)):
                    raise
                with self._lock:
                    self._wait_slots.release()
                    slot_released = True
                if time.time() >= row["deadline"]:
                    app.store.finish(identity, "failed", {"status": "failed", "value": {"failure": {"code": "deadline_exhausted"}}})
                return
            app.store.mark_submitted(identity)
            host_getter = getattr(app, "_runtime_host", None)
            rhost = host_getter() if callable(host_getter) else getattr(app, "host", None)
            if rhost is not None:
                rhost.wake(row["run_id"])
            thread = threading.Thread(target=self._wait, args=(row, context), daemon=True,
                                      name="agent-wait-" + identity[:8])
            with self._lock:
                self._waiters[identity] = thread
                self._wait_threads.add(thread)
                start_attempted = True
                thread.start()
        except BaseException:
            with self._lock:
                if start_attempted:
                    # An interruption of Thread.start may race a thread that
                    # has already begun; neither assume it is absent nor
                    # release the slot a live waiter will release itself.
                    self._start_uncertain = True
                else:
                    self._waiters.pop(identity, None)
                    if 'thread' in locals():
                        self._wait_threads.discard(thread)
                    if not slot_released:
                        self._wait_slots.release()
            raise

    def tool(self, caller, name, arguments):
        """Trusted tool bridge. Model arguments contain no caller authority."""
        from .tools import ToolCallError
        app, row = self.app, caller.row
        if not caller.control_lock.acquire(blocking=False):
            raise ToolCallError("agent_control_busy")
        try:
            if name in {"agent_cancel", "agent_resume"}:
                return self.control(caller, name, arguments)
            if name == "agent_wait":
                if set(arguments) != {"invocation_id"} or type(arguments["invocation_id"]) is not str:
                    raise ToolCallError("agent_arguments_invalid")
                target = app.store.get(arguments["invocation_id"])
                if target["run_id"] != row["run_id"]:
                    raise ToolCallError("agent_scope_denied")
                if (target["invocation_id"] != row["invocation_id"] and target["parent_invocation_id"] != row["invocation_id"]
                        and row["agent"] not in target["config"]["access"]["read_artifacts"]
                        and "*" not in target["config"]["access"]["read_artifacts"]):
                    raise ToolCallError("agent_permission_denied")
                return self.wait(caller, target["invocation_id"])
            if name.startswith("agent_group_") or name == "agent_rework":
                return self.groups.tool(caller, name, arguments)
            if name in {"agent_call", "agent_send"}:
                if (
                    type(arguments) is not dict
                    or not {"agent", "input"} <= set(arguments)
                    or set(arguments) - {"agent", "input", "request_id", "timeout_seconds"}
                ):
                    raise ToolCallError("agent_arguments_invalid")
                timeout_seconds = arguments.get("timeout_seconds")
                if timeout_seconds is not None:
                    if (
                        type(timeout_seconds) not in (int, float)
                        or not math.isfinite(timeout_seconds)
                        or timeout_seconds <= 0
                    ):
                        raise ToolCallError("agent_arguments_invalid")
                    timeout_seconds = float(timeout_seconds)
                request_id = arguments.get("request_id")
                if request_id is None:
                    role_arg = arguments["agent"]
                    if type(role_arg) is not str or not role_arg.strip():
                        raise ToolCallError("agent_arguments_invalid")
                    from .store import encode
                    try:
                        encoded_key = encode({
                            "op": name,
                            "caller": row["invocation_id"],
                            "agent": role_arg,
                            "input": arguments["input"],
                        })
                    except (TypeError, ValueError, RecursionError) as exc:
                        raise ToolCallError("agent_arguments_invalid") from exc
                    request_id = "auto:" + hashlib.sha256(encoded_key.encode("utf-8")).hexdigest()[:32]
                admit_args = {
                    "agent": arguments["agent"],
                    "input": arguments["input"],
                    "request_id": request_id,
                }
                call_deadline = None if timeout_seconds is None else time.time() + timeout_seconds
                response = self.admit(
                    caller,
                    name,
                    admit_args,
                    timeout_seconds=timeout_seconds,
                    deadline=call_deadline,
                )
                if name == "agent_send":
                    return response
                remaining = None if call_deadline is None else max(0.0, call_deadline - time.time())
                return self.wait(caller, response["invocation_id"], timeout_seconds=remaining)
            response = self.admit(caller, name, arguments)
            if name == "agent_send":
                return response
            return self.wait(caller, response["invocation_id"])
        finally:
            caller.control_lock.release()

    def control(self, caller, name, arguments):
        """Admit control under the actual caller's SDK effect, then project it.

        The ordinary committed receipt authorizes the command. Projection and
        external Kernel revocation span separate stores; later revocation does
        not establish that an already accepted command was rolled back.
        """
        from .tools import ToolCallError
        from .store import AgentConflictError
        from .control_operations import ControlAuthorityError
        from ..execution_kernel import EffectClaimConflictError, EffectConflictError
        operation = "cancel" if name == "agent_cancel" else "resume"
        field = "invocation_id" if operation == "cancel" else "agent"
        if (type(arguments) is not dict or set(arguments) != {field, "request_id"}
                or any(type(value) is not str or not value.strip() or len(value) > 256
                       for value in arguments.values())):
            raise ToolCallError("agent_arguments_invalid")
        app, row = self.app, caller.row
        target, request_id = arguments[field], arguments["request_id"]
        request = {"operation": operation, "target": target, "request_id": request_id}
        effect_id = "control-admit:" + row["invocation_id"] + ":" + request_id
        with app._lock:
            if caller.cancelled():
                raise ToolCallError("agent_authority_ended")
            lease = caller.kernel_context.lease
            current = app.spec.to_dict()["agents"].get(target) if operation == "resume" else None
            origin = {"identity": {"effect_id": effect_id, "execution_id": lease.execution_id,
                "lease_id": lease.lease_id, "attempt": lease.attempt, "fence": lease.fence},
                "budget_envelope": caller.kernel_context.budget_envelope.to_dict()}
            # This local read-only validation must precede effect preparation:
            # a callback exception represents uncertainty to HandlerEffects.
            try:
                app.control_operations.preflight(row["invocation_id"], request_id, operation,
                    target, origin, current_config=current)
            except ControlAuthorityError as exc:
                raise ToolCallError(exc.code) from exc
            except AgentConflictError as exc:
                raise ToolCallError("agent_request_conflict") from exc
            except (PermissionError, KeyError) as exc:
                raise ToolCallError("agent_permission_denied") from exc
            except (TypeError, ValueError) as exc:
                raise ToolCallError("agent_arguments_invalid") from exc
            def persist():
                return app.control_operations.request(row["invocation_id"], request_id, operation,
                    target, origin, current_config=current)
            try:
                receipt = caller.kernel_context.effects.execute_once(effect_id,
                    "agent.control.admission", request, persist)
                if receipt != {"status": "requested"}:
                    raise ToolCallError("agent_control_unknown")
                state = app.control_operations.project(row["invocation_id"], request_id, current_config=current)
            except EffectClaimConflictError as exc:
                raise ToolCallError("agent_control_unknown") from exc
            except EffectConflictError as exc:
                raise ToolCallError("agent_request_conflict") from exc
        return {"status": state}

    def project_controls(self):
        """Resume accepted Agent intents after a host interruption, under app lock."""
        settings = self.app.spec.to_dict()["agents"]
        items = self.app.control_operations.pending(after=getattr(self, "_control_cursor", None))
        for item in items:
            self.app.control_operations.project(item["caller_invocation_id"], item["request_id"],
                current_config=settings.get(item["target"]) if item["operation"] == "resume" else None)
        self._control_cursor = ((items[-1]["caller_invocation_id"], items[-1]["request_id"])
                                if len(items) == 100 else None)

    def preflight_admit(self, caller, name, arguments, *, check_permissions=True):
        """Validate deterministic child policy without creating an effect or intent."""
        from .tools import ToolCallError
        app, row = self.app, caller.row
        if set(arguments) != {"agent", "input", "request_id"}:
            raise ToolCallError("agent_arguments_invalid")
        role, request_id = arguments["agent"], arguments["request_id"]
        if type(role) is not str or type(request_id) is not str or not request_id.strip() or len(request_id) > 256:
            raise ToolCallError("agent_arguments_invalid")
        plan = app.store.plan(row["run_id"])["document"]
        definition = plan["roles"].get(role)
        action = "invoke" if name in {"agent_call", "agent_group_call"} else "send"
        if definition is None or (row["agent"] not in definition["config"]["access"][action]
                                  and "*" not in definition["config"]["access"][action]):
            raise ToolCallError("agent_permission_denied")
        if check_permissions and app.permissions_status(role)["denied"]:
            # The sole external preflight caller is explicit group rework.
            # A pre-existing route-group effect must reach execute_once so it
            # can verify exact replay or report its existing unknown/conflict;
            # no new child effect may be created without the later locked check.
            try:
                app.runtime.kernel.get_effect("route-group:" + row["invocation_id"] + ":" + request_id)
            except KeyError:
                raise ToolCallError("agent_permissions_revoked") from None
        config = definition["config"]
        if config["lifetime"] == "service":
            raise ToolCallError("agent_service_session_required")
        if config["dependencies"] or config["inputs"]:
            raise ToolCallError("agent_target_requires_bindings")
        roots = set(app._resolve_workspace(config)["roots"])
        if roots and any(roots.intersection(app._resolve_workspace(ancestor["config"])["roots"])
                         for ancestor in app._ancestors(row)):
            # A caller retains its writer ownership while waiting for child
            # work. Refuse a deterministic ownership cycle before an effect.
            raise ToolCallError("agent_workspace_ancestor_conflict")
        if not definition["prompt"] and arguments["input"] in (None, "", {}, []):
            raise ToolCallError("agent_task_missing")
        root = app.store.get(row["root_invocation_id"])
        if row["depth"] + 1 > min(item["config"]["budget"]["call_depth"] for item in app._ancestors(row)):
            raise ToolCallError("agent_depth_exhausted")
        if caller.cancelled():
            raise ToolCallError("agent_authority_ended")
        # Capture the current caller's SDK clock floor and constraints,
        # not a newly minted duration at controller dispatch time.
        budget = caller.kernel_context.budget
        if budget.remaining_work_seconds is None or budget.remaining_work_seconds <= 0:
            raise ToolCallError("agent_budget_exhausted")
        if app.task_instances.enabled(config):
            from .task_instances import TaskInstanceError
            prospective = {"agent": role, "config": config, "input": arguments["input"],
                           "invocation_id": "prospective", "problem_id": row["problem_id"]}
            try:
                app.task_instances._keys(prospective, None)
            except TaskInstanceError as exc:
                raise ToolCallError("agent_instance_invalid") from exc
        return plan, definition, config, root, action

    def admit(self, caller, name, arguments, *, group_id=None, source_group_id=None, bindings=None, round=None,
              namespace="ordinary", route=None, timeout_seconds=None, deadline=None):
        """Persist a child intent under the actual caller's ordinary effect."""
        from .tools import ToolCallError
        app, row = self.app, caller.row
        if namespace not in {"ordinary", "route"}:
            raise ValueError("invalid admission namespace")
        if namespace == "route":
            if (name != "agent_group_send" or type(route) is not dict
                    or set(route) != {"group_id", "review_invocation_id", "member_invocation_id", "request_id"}
                    or route["request_id"] != arguments.get("request_id")):
                raise ValueError("invalid route admission")
        elif route is not None:
            raise ValueError("ordinary admission cannot contain a route")
        plan, definition, config, root, action = self.preflight_admit(caller, name, arguments, check_permissions=False)
        role, request_id = arguments["agent"], arguments["request_id"]
        request = {"action": action, **arguments}
        if timeout_seconds is not None:
            request["timeout_seconds"] = float(timeout_seconds)
        if name in {"agent_group_send", "agent_group_call"}:
            # The group consumer is not itself a member of the closed group.
            # Record its source separately from store.node's membership argument.
            request.update(operation=name, group_id=group_id if name == "agent_group_send" else source_group_id,
                           bindings=[] if bindings is None else bindings,
                           round=row["round"] if round is None else round)
        if namespace == "route":
            request["route"] = route
        prefix = "call-admit:" if namespace == "ordinary" else "route-child:"
        effect_id = prefix + row["invocation_id"] + ":" + request_id
        lease = caller.kernel_context.lease
        origin = {"identity": {"effect_id": effect_id, "execution_id": lease.execution_id,
            "lease_id": lease.lease_id, "attempt": lease.attempt, "fence": lease.fence},
            "request": request, "budget_envelope": caller.kernel_context.budget_envelope.to_dict()}

        def persist():
            key_prefix = "call:" if namespace == "ordinary" else "route-child:"
            child_deadline = min(row["deadline"], root["deadline"])
            if deadline is not None:
                child_deadline = min(child_deadline, float(deadline))
            elif timeout_seconds is not None:
                child_deadline = min(child_deadline, time.time() + float(timeout_seconds))
            target = app.store.node(root, key=key_prefix + row["invocation_id"] + ":" + request_id,
                agent=role, config=config, input=arguments["input"], prompt=definition["prompt"], bindings=[] if bindings is None else bindings,
                parent_invocation_id=row["invocation_id"], depth=row["depth"] + 1, round=row["round"] if round is None else round,
                origin=origin, deadline=child_deadline, group_id=group_id)
            return {"invocation_id": target["invocation_id"]}

        # Serializes host cancellation with intent persistence. The SDK
        # effect commit independently fences the actual admission; this
        # callback never starts a child or forwards a model request.
        with app._lock:
            from ..execution_kernel import EffectClaimConflictError, EffectConflictError
            try:
                old_admission = app.runtime.kernel.get_effect(effect_id)
            except KeyError:
                old_admission = None
            if caller.cancelled():
                raise ToolCallError("agent_authority_ended")
            if old_admission is None and app.permissions_status(role)["denied"]:
                raise ToolCallError("agent_permissions_revoked")
            if namespace == "route" and app.store.group_get(group_id)["state"] == "closed" and old_admission is None:
                raise ToolCallError("agent_group_closed")
            if old_admission is None and action == "invoke" and app.task_instances.enabled(config):
                prospective = {"agent": role, "config": config, "input": arguments["input"],
                    "invocation_id": "prospective", "problem_id": row["problem_id"]}
                from .task_instances import TaskInstanceError
                try:
                    with app.store.transaction() as db:
                        instance = app.task_instances.prospective_instance(db, prospective,
                            frozen_epoch=plan["task_epochs"][role])
                except TaskInstanceError as exc:
                    raise ToolCallError("agent_instance_invalid") from exc
                if instance is not None and instance["owner"] is not None:
                    self._check_wait_path(row["invocation_id"], instance["owner"])
            try:
                response = caller.kernel_context.effects.execute_once(effect_id, "agent.call.admission", request, persist)
            except EffectClaimConflictError as exc:
                raise ToolCallError("agent_group_admission_unknown" if namespace == "route" else "agent_admission_unknown") from exc
            except EffectConflictError as exc:
                raise ToolCallError("agent_request_conflict") from exc
            # A receipt alone does not prove that the Agent-owned intent still
            # carries the same provenance. This also refuses ambiguous legacy
            # group consumers replayed through an ordinary call.
            try:
                target = app.store.get(response["invocation_id"])
                saved_request = target["content"]["origin"]["request"]
                expected_bindings = [] if bindings is None else bindings
                if saved_request != request or target["bindings"] != expected_bindings:
                    raise ToolCallError("agent_request_conflict")
            except (KeyError, TypeError) as exc:
                raise ToolCallError("agent_request_conflict") from exc
        return response

    def diagnose(self, caller, intent):
        """Admit a diagnostic through the exact live caller's ordinary effect."""
        from .supervision import artifact_versions, validate_policy
        from .tools import ToolCallError
        if not caller.control_lock.acquire(blocking=False):
            raise ToolCallError("agent_control_busy")
        try:
            app = self.app
            if type(intent) is not dict or type(intent.get("incident_id")) is not str:
                raise ToolCallError("agent_supervision_invalid")
            with app._lock:
                if caller.supervision_stop.is_set():
                    raise ToolCallError("agent_supervision_stopped")
                current = app.store.get(caller.row["invocation_id"])
                root = app.store.get(current["root_invocation_id"])
                lease = caller.kernel_context.lease
                identity = {"run_id": current["run_id"], "invocation_id": current["invocation_id"],
                            "execution_id": lease.execution_id, "attempt": lease.attempt, "fence": lease.fence}
                saved = app.supervision.incident(intent["incident_id"])
                if saved is None or saved["state"] not in {"pending", "dispatched"}:
                    raise ToolCallError("agent_supervision_stale")
                expected = {key: saved[key] for key in ("incident_id", "identity", "generation", "diagnostic_agent",
                            "observed_at", "artifact_versions", "reason")}
                supplied = {key: intent.get(key) for key in expected}
                extra_keys = set(intent) - (set(expected) | {"state"})
                if (not (extra_keys <= {"metrics", "actions"})
                        or not (set(expected) | {"state"}).issubset(intent)
                        or intent["state"] != "pending"
                        or expected != supplied
                        or saved["identity"] != identity
                        or any(k in intent and intent[k] != saved.get(k) for k in ("metrics", "actions"))):
                    raise ToolCallError("agent_supervision_stale")
                try:
                    policy = current["config"]["supervision"]
                    validate_policy(policy, agent=current["agent"])
                except (KeyError, ValueError) as exc:
                    raise ToolCallError("agent_supervision_invalid") from exc
                if not policy["enabled"] or policy["diagnostic_agent"] != saved["diagnostic_agent"]:
                    raise ToolCallError("agent_supervision_stale")
                if (current["run_id"] != caller.row["run_id"] or current["agent"] != caller.row["agent"]
                        or (current.get("command") or {}).get("execution_id") != lease.execution_id
                        or root["run_id"] != current["run_id"] or root["cancel_requested"]
                        or current["cancel_requested"] or root["state"] in {"failed", "cancelled", "recovery_required"}
                        or time.time() >= min(current["deadline"], root["deadline"])
                        or getattr(caller, "_authority_cancelled", caller.cancelled)()):
                    raise ToolCallError("agent_authority_ended")
                snapshot = app.runtime.kernel.get(lease.execution_id)
                if (snapshot.state != "running" or snapshot.attempt != lease.attempt or snapshot.fence != lease.fence
                        or snapshot.lease is None or snapshot.lease.lease_id != lease.lease_id):
                    raise ToolCallError("agent_authority_ended")
                budget = caller.kernel_context.budget
                if budget.remaining_work_seconds is None or budget.remaining_work_seconds <= 0:
                    raise ToolCallError("agent_budget_exhausted")
                if ("artifact_versions" in policy["metrics"]
                        and artifact_versions(app.store, current["invocation_id"]) != saved["artifact_versions"]):
                    raise ToolCallError("agent_supervision_stale")
                request_id = "supervision:" + saved["incident_id"]
                effect_id = "call-admit:" + current["invocation_id"] + ":" + request_id
                if saved["state"] == "dispatched":
                    target = app.store.get(saved["target_invocation_id"])
                    origin = target["content"].get("origin", {})
                    if (origin.get("identity") != saved["receipt_identity"]
                            or saved["receipt_identity"].get("effect_id") != effect_id
                            or self.admission(target) != "admitted"):
                        raise ToolCallError("agent_supervision_receipt_unknown")
                    return {"invocation_id": target["invocation_id"]}
                if caller.supervision_stop.is_set():
                    raise ToolCallError("agent_supervision_stopped")
                response = self.admit(caller, "agent_send", {"agent": saved["diagnostic_agent"],
                    "input": {"supervision_observation": expected}, "request_id": request_id})
                target = app.store.get(response["invocation_id"])
                origin = target["content"].get("origin", {})
                receipt = origin.get("identity")
                if (not isinstance(receipt, dict) or receipt.get("effect_id") != effect_id
                        or receipt.get("execution_id") != lease.execution_id
                        or receipt.get("lease_id") != lease.lease_id
                        or receipt.get("attempt") != lease.attempt or receipt.get("fence") != lease.fence
                        or self.admission(target) != "admitted"):
                    raise ToolCallError("agent_supervision_receipt_unknown")
                try:
                    app.supervision.mark_dispatched(saved, target["invocation_id"], receipt)
                except ValueError as exc:
                    raise ToolCallError("agent_supervision_stale") from exc
                return response
        finally:
            caller.control_lock.release()

    def _check_wait_path(self, source, target_id):
        """Include implicit instance-writer waits in the dynamic wait graph."""
        from .tools import ToolCallError
        app, current, seen = self.app, target_id, {source}
        while current is not None:
            if current in seen:
                raise ToolCallError("agent_wait_cycle")
            seen.add(current)
            waiting = app._waiting.get(current)
            if waiting is not None:
                current = waiting
                continue
            row = app.store.get(current)
            task = row.get("task")
            current = (task["owner"] if row["state"] not in _TERMINAL and task is not None
                       and task["owner"] not in (None, row["invocation_id"]) else None)

    def wait(self, caller, target_id, *, timeout_seconds=None):
        from .tools import ToolCallError
        app, source = self.app, caller.row["invocation_id"]
        slice_deadline = (
            None
            if timeout_seconds is None
            else min(caller.row["deadline"], time.time() + float(timeout_seconds))
        )
        with app._lock:
            self._check_wait_path(source, target_id)
            app._waiting[source] = target_id
        yielded = False
        try:
            app.admission.yield_slot(source)
            yielded = True
            cond = getattr(app, "_invocation_wakeup", None)
            host_active = bool(getattr(app, "_started", False) and getattr(app, "host", None) is not None)
            while True:
                if caller.cancelled():
                    raise ToolCallError("agent_authority_ended")
                seq = None
                if cond is not None:
                    with cond:
                        seq = getattr(app, "_invocation_seq", 0)
                app._pump()
                target = app.store.get(target_id)
                if target["state"] == "succeeded":
                    return {"invocation_id": target_id, "status": "succeeded",
                            "output": target["result"]["value"]["output"], "artifacts": app.store.artifacts(target_id)}
                if target["state"] in _TERMINAL:
                    return {"invocation_id": target_id, "status": target["state"], "result": target["result"]}
                if slice_deadline is not None and time.time() >= slice_deadline:
                    raise ToolCallError("agent_wait_timeout")
                with app._lock:
                    predecessors = set()
                    for waiting in app._waiting:
                        current, seen = waiting, set()
                        while current in app._waiting and current not in seen:
                            seen.add(current)
                            current = app._waiting[current]
                            if current == target_id:
                                predecessors.add(waiting)
                                break
                if app.admission.retained_memory_blocks(target_id, predecessors):
                    # The admitted child remains queued. Report the impossible
                    # wait so its caller can finish and release real resources;
                    # do not pretend cancellation proves resource cleanup.
                    raise ToolCallError("agent_memory_deadlock")
                effective_deadline = caller.row["deadline"] if slice_deadline is None else slice_deadline
                wait_for = min(.25 if host_active else .05, max(.005, effective_deadline - time.time()))
                if cond is not None:
                    with cond:
                        if getattr(app, "_invocation_seq", 0) == seq:
                            cond.wait(wait_for)
                else:
                    wakeup = getattr(self, "_state_wakeup", None)
                    if wakeup is None:
                        self._state_wakeup = wakeup = threading.Event()
                    wakeup.wait(wait_for)
                    wakeup.clear()
        finally:
            with app._lock:
                app._waiting.pop(source, None)
            if yielded:
                app.admission.resume(source, deadline=time.monotonic() + max(0, caller.row["deadline"] - time.time()),
                                     active=lambda: not caller.cancelled())

    def execute(self, run_id, context):
        app = self.app
        with self._lock:
            if run_id in self._contexts:
                raise RuntimeError("controller already active")
            self._contexts[run_id] = context
        try:
            while _poll_active(context, app):
                cond = getattr(app, "_invocation_wakeup", None)
                if cond is not None:
                    with cond:
                        seq = getattr(app, "_invocation_seq", 0)
                else:
                    seq = None
                with app._lock:
                    app._pump()
                    rows = app.store.run_rows(run_id)
                    for row in rows:
                        if row["state"] == "staged" and not row["cancel_requested"]:
                            if not _poll_active(context, app):
                                raise RuntimeError("controller authority ended")
                            self.dispatch(row, context)
                    plan = app.store.plan(run_id)
                    expected = {"role:" + role for role in plan["document"]["agents"]
                                if role != plan["document"]["root"]}
                    complete = expected <= {row["plan_key"] for row in rows} and all(row["state"] in _TERMINAL for row in rows)
                    with self._lock:
                        waiting = any(row["invocation_id"] in self._waiters for row in rows)
                    if complete and not waiting:
                        if any(row["state"] == "recovery_required" for row in rows):
                            # Do not conclude success or discard unknown children.
                            raise RuntimeError("child recovery is required")
                        if not _poll_active(context, app):
                            raise RuntimeError("controller authority ended")
                        group_failure = self.groups.completion_failure(run_id)
                        if group_failure:
                            return {"outcome": "failed", "failure": {"code": group_failure}}
                        return {"outcome": "succeeded" if all(row["state"] == "succeeded" for row in rows) else "failed"}
                    hosted = getattr(app, "_foreground_owner", None) is not None
                    host_active = bool(getattr(app, "_started", False) and getattr(app, "host", None) is not None)
                if cond is not None:
                    with cond:
                        if getattr(app, "_invocation_seq", 0) == seq:
                            cond.wait(.25 if host_active else (.05 if hosted else .02))
                else:
                    time.sleep(.02)
            raise RuntimeError("controller authority ended")
        finally:
            with self._lock:
                self._contexts.pop(run_id, None)

    def snapshot(self, run_id):
        saved = self.app.store.controller(run_id)
        if saved is None:
            return None
        try:
            snapshot = self.app.orchestrator.sync_execution(saved["command"]["execution_id"])
        except ExecutionNotFoundError:
            return None
        return snapshot

    def reconcile_controller(self, run_id):
        """A dead controller cannot silently leave dispatchable intentions."""
        snapshot = self.snapshot(run_id)
        if snapshot is None or (snapshot.result is None and snapshot.state != "recovery_required"):
            return
        app = self.app
        rows = app.store.run_rows(run_id)
        for row in rows:
            if row["state"] in _TERMINAL:
                continue
            # Inspect the original child receipt. Never submit another child
            # under a replacement controller lease or call it a clean failure.
            child = None
            if row["command"] is not None:
                try:
                    child = app.runtime.kernel.get(row["command"]["execution_id"])
                except ExecutionNotFoundError:
                    pass
            if child is not None:
                if child.result is not None:
                    app._reconcile_child(row)
                    continue
                try:
                    app.runtime.cancel(child.execution_id, expected_revision=child.revision,
                                       reason="agent controller ended")
                except Exception:
                    pass  # No inferred cleanup or business result from an exception.
                app.store.finish(row["invocation_id"], "recovery_required",
                    {"status": "recovery_required", "value": {"failure": {"code": "controller_ended"}}})
            else:
                app.store.finish(row["invocation_id"], "failed", {"status": "failed", "value": {
                    "outcome": "failed", "failure": {"code": "controller_ended_before_dispatch"}}})

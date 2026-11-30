"""SDK-bound closed call groups; stored membership is never a role lookup."""
from __future__ import annotations

from .authority import AdmissionOrigin
from .store import _group_request_key
from .tools import ToolCallError


class GroupTools:
    def __init__(self, coordination):
        self.coordination = coordination
        self.app = coordination.app

    @staticmethod
    def _request_id(value):
        if type(value) is not str or not value.strip() or len(value) > 256:
            raise ToolCallError("agent_arguments_invalid")
        return value

    def _origin(self, caller, request_id, request, *, namespace="ordinary"):
        if caller.cancelled():
            raise ToolCallError("agent_authority_ended")
        remaining = caller.kernel_context.budget.remaining_work_seconds
        if remaining is None or remaining <= 0:
            raise ToolCallError("agent_budget_exhausted")
        lease = caller.kernel_context.lease
        prefix = "group-admit:" if namespace == "ordinary" else "route-group:"
        return {"identity": {"effect_id": prefix + caller.row["invocation_id"] + ":" + request_id,
            "execution_id": lease.execution_id, "lease_id": lease.lease_id,
            "attempt": lease.attempt, "fence": lease.fence}, "request": request,
            "budget_envelope": caller.kernel_context.budget_envelope.to_dict()}

    def _receipt(self, origin, response):
        value = AdmissionOrigin(**origin["identity"], request=origin["request"], response=response)
        try:
            record = self.app.runtime.kernel.get_effect(value.effect_id)
        except KeyError:
            record = None
        verdict = value.classify(record)
        if verdict != "admitted":
            raise ToolCallError("agent_group_admission_pending" if verdict == "pending" else "agent_group_admission_unknown")

    def _get(self, caller, group_id, *, closed=False):
        if type(group_id) is not str or not group_id:
            raise ToolCallError("agent_arguments_invalid")
        try:
            group = self.app.store.group_get(group_id)
        except KeyError as exc:
            raise ToolCallError("agent_group_unknown") from exc
        row = caller.row
        if any(group[key] != row[key] for key in ("root_invocation_id", "run_id", "problem_id")):
            raise ToolCallError("agent_scope_denied")
        if group["owner_invocation_id"] != row["invocation_id"]:
            raise ToolCallError("agent_permission_denied")
        if group["round"] != row["round"] and group.get("lineage") is None:
            raise ToolCallError("agent_scope_denied")
        self._receipt(group["open_origin"], {"group_id": group_id})
        if closed:
            if group["state"] != "closed":
                raise ToolCallError("agent_group_not_closed")
            self._receipt(group["close_origin"], {"group_id": group_id, "members": group["members"]})
        return group

    def _results(self, caller, group):
        members = []
        for identity in group["members"]:
            result = self.coordination.wait(caller, identity)
            row = self.app.store.get(identity)
            if any(row[key] != group[key] for key in ("root_invocation_id", "run_id", "problem_id", "round")):
                raise ToolCallError("agent_scope_denied")
            result.update(agent=row["agent"], round=row["round"], problem_id=row["problem_id"])
            if result["status"] == "succeeded":
                result["artifact_versions"] = {name: self.app.store.artifact_history(identity, name)[-1]["version"]
                    for name in result["artifacts"]}
            members.append(result)
        status = ("recovery_required" if any(item["status"] == "recovery_required" for item in members)
                  else "succeeded" if all(item["status"] == "succeeded" for item in members) else "failed")
        return {"group_id": group["group_id"], "status": status, "members": members}

    def completion_failure(self, run_id):
        for group in self.app.store.groups_for_run(run_id):
            try:
                self._receipt(group["open_origin"], {"group_id": group["group_id"]})
                if group["state"] != "closed":
                    return "agent_group_unclosed"
                self._receipt(group["close_origin"], {"group_id": group["group_id"], "members": group["members"]})
            except ToolCallError as exc:
                return exc.code
        return None

    def tool(self, caller, name, arguments):
        app, row = self.app, caller.row
        expected = {
            "agent_group_open": {"request_id"},
            "agent_group_send": {"group_id", "agent", "input", "request_id"},
            "agent_group_close": {"group_id", "request_id"},
            "agent_group_wait": {"group_id"},
            "agent_group_call": {"group_id", "agent", "input", "request_id"},
            "agent_group_rework": {"group_id", "review_invocation_id", "request_id"},
            "agent_rework": {"group_id", "review_invocation_id", "member_invocation_id", "request_id"},
        }
        if name not in expected or set(arguments) != expected[name]:
            raise ToolCallError("agent_arguments_invalid")
        if name == "agent_group_open":
            request_id = self._request_id(arguments["request_id"])
            request = {"action": name, **arguments}
            origin = self._origin(caller, request_id, request)
            def persist_open():
                group = app.store.group_open(row, request_id, origin)
                return {"group_id": group["group_id"]}
            with app._lock:
                return caller.kernel_context.effects.execute_once(origin["identity"]["effect_id"],
                    "agent.call.admission", request, persist_open)
        group = self._get(caller, arguments["group_id"], closed=name in {"agent_group_wait", "agent_group_call", "agent_group_rework", "agent_rework"})
        if name == "agent_rework":
            return self._route(caller, group, arguments)
        if name == "agent_group_send":
            request_id = self._request_id(arguments["request_id"])
            if group["state"] != "open":
                # Reject a new late addition before creating an SDK effect.
                # Existing effects still pass through exact request replay.
                try:
                    app.runtime.kernel.get_effect("call-admit:" + row["invocation_id"] + ":" + request_id)
                except KeyError as exc:
                    raise ToolCallError("agent_group_closed") from exc
            task = {key: arguments[key] for key in ("agent", "input", "request_id")}
            bindings = None
            if group.get("lineage") is not None:
                lineage = group["lineage"]
                review = self._review(caller, lineage["review_invocation_id"], lineage["source_group_id"])
                feedback = self._feedback(review)
                task["input"] = {"input": arguments["input"], "review_feedback": feedback,
                    "logical_reviewer_id": lineage["logical_reviewer_id"]}
                bindings = feedback["bindings"]
            return self.coordination.admit(caller, name, task,
                group_id=group["group_id"], bindings=bindings, round=group["round"])
        if name == "agent_group_close":
            request_id = self._request_id(arguments["request_id"])
            if group["state"] == "closed" and group["close_request_id"] != request_id:
                raise ToolCallError("agent_group_closed")
            request = {"action": name, **arguments}
            origin = self._origin(caller, request_id, request)
            def persist_close():
                closed = app.store.group_close(row, group["group_id"], request_id, origin)
                return {"group_id": closed["group_id"], "members": closed["members"]}
            with app._lock:
                return caller.kernel_context.effects.execute_once(origin["identity"]["effect_id"],
                    "agent.call.admission", request, persist_close)
        if name == "agent_group_rework":
            return self._rework(caller, group, arguments)
        if name == "agent_group_call" and not group["members"]:
            raise ToolCallError("agent_group_empty")
        results = self._results(caller, group)
        if name == "agent_group_wait":
            return results
        if results["status"] != "succeeded":
            raise ToolCallError("agent_group_upstream_failure")
        bindings = []
        for index, item in enumerate(results["members"]):
            source = {"group_id": group["group_id"], "invocation_id": item["invocation_id"],
                "agent": item["agent"], "run_id": group["run_id"], "problem_id": group["problem_id"], "round": item["round"]}
            bindings.append({**source, "member": "output", "path": ["group", "members", index, "output"]})
            for artifact, version in item["artifact_versions"].items():
                bindings.append({**source, "member": "artifacts." + artifact, "version": version,
                    "path": ["group", "members", index, "artifacts", artifact]})
        input = {"input": arguments["input"], "group": results}
        if group.get("lineage") is not None:
            lineage = group["lineage"]
            review = self._review(caller, lineage["review_invocation_id"], lineage["source_group_id"])
            if arguments["agent"] != review["agent"]:
                raise ToolCallError("agent_rework_reviewer_mismatch")
            feedback = self._feedback(review)
            input.update(review_feedback=feedback, logical_reviewer_id=lineage["logical_reviewer_id"])
            bindings.extend(feedback["bindings"])
        response = self.coordination.admit(caller, name, {"agent": arguments["agent"],
            "input": input, "request_id": arguments["request_id"]}, source_group_id=group["group_id"],
            bindings=bindings, round=group["round"])
        return self.coordination.wait(caller, response["invocation_id"])

    def _review(self, caller, identity, group_id):
        if type(identity) is not str or not identity:
            raise ToolCallError("agent_arguments_invalid")
        try:
            review = self.app.store.get(identity)
        except KeyError as exc:
            raise ToolCallError("agent_rework_review_invalid") from exc
        source = self._get(caller, group_id, closed=True)
        if (not source["members"] or review["state"] != "succeeded" or review["parent_invocation_id"] != caller.row["invocation_id"]
                or any(review[key] != source[key] for key in ("root_invocation_id", "run_id", "problem_id", "round"))
                or not isinstance(review["input"], dict) or not isinstance(review["input"].get("group"), dict)
                or review["input"]["group"].get("group_id") != group_id
                or {item["invocation_id"] for item in review["bindings"] if item.get("group_id") == group_id} != set(source["members"])):
            raise ToolCallError("agent_rework_review_invalid")
        try:
            snapshot = self.app.runtime.kernel.get(review["command"]["execution_id"])
            effect = self.app.runtime.kernel.get_effect("runtime:" + identity)
        except KeyError as exc:
            raise ToolCallError("agent_rework_review_unknown") from exc
        if (snapshot.state != "succeeded" or snapshot.result is None or snapshot.result.status != "succeeded"
                or effect.state != "committed" or effect.name != "agent.runtime"
                or effect.execution_id != snapshot.execution_id or effect.request != {"invocation_id": identity}
                or (effect.attempt, effect.fence) != (snapshot.attempt, snapshot.fence)
                or any(getattr(effect, key) is not None for key in ("recovery_id", "recovery_decision", "resolved_at", "indeterminate_at"))):
            raise ToolCallError("agent_rework_review_unknown")
        return review

    def _feedback(self, review):
        identity = review["invocation_id"]
        artifacts = self.app.store.artifacts(identity)
        versions = {name: self.app.store.artifact_history(identity, name)[-1]["version"] for name in artifacts}
        source = {"invocation_id": identity, "agent": review["agent"], "run_id": review["run_id"],
            "problem_id": review["problem_id"], "round": review["round"]}
        bindings = [{**source, "member": "output", "path": ["review_feedback", "output"]}]
        bindings.extend({**source, "member": "artifacts." + name, "version": version,
            "path": ["review_feedback", "artifacts", name]} for name, version in versions.items())
        return {**source, "output": review["result"]["value"]["output"], "artifacts": artifacts,
            "artifact_versions": versions, "bindings": bindings}

    def _rework(self, caller, group, arguments):
        request_id = self._request_id(arguments["request_id"])
        self._review(caller, arguments["review_invocation_id"], group["group_id"])
        for successor in self.app.store.groups_for_run(group["run_id"]):
            if (successor.get("lineage") or {}).get("source_group_id") == group["group_id"]:
                if (successor["open_request_id"] != request_id
                        or successor["lineage"]["review_invocation_id"] != arguments["review_invocation_id"]):
                    raise ToolCallError("agent_rework_conflict")
        request = {"action": "agent_group_rework", **arguments}
        origin = self._origin(caller, request_id, request)
        def persist():
            next_group = self.app.store.group_rework(caller.row, group["group_id"],
                arguments["review_invocation_id"], request_id, origin)
            return {"group_id": next_group["group_id"]}
        with self.app._lock:
            return caller.kernel_context.effects.execute_once(origin["identity"]["effect_id"],
                "agent.call.admission", request, persist)

    def _route(self, caller, group, arguments):
        request_id = self._request_id(arguments["request_id"])
        member_id = arguments["member_invocation_id"]
        if type(member_id) is not str or member_id not in group["members"]:
            raise ToolCallError("agent_rework_member_invalid")
        review = self._review(caller, arguments["review_invocation_id"], group["group_id"])
        role = review["config"]["recovery"]["rework"]
        member = self.app.store.get(member_id)
        if role is None or member["agent"] != role:
            raise ToolCallError("agent_rework_member_invalid")
        plan = self.app.store.plan(group["run_id"])["document"]
        definition = plan["roles"].get(role)
        if (definition is None or definition["config"]["lifetime"] != "task"
                or definition["config"]["dependencies"] or definition["config"]["inputs"]
                or (caller.row["agent"] not in definition["config"]["access"]["send"]
                    and "*" not in definition["config"]["access"]["send"])):
            raise ToolCallError("agent_permission_denied")
        results = self._results(caller, group)
        if any(item["status"] not in {"succeeded", "failed"} for item in results["members"]):
            raise ToolCallError("agent_group_upstream_failure")
        feedback = self._feedback(review)
        original_input = member["input"]
        if group.get("lineage") is not None:
            if not isinstance(original_input, dict) or "input" not in original_input:
                raise ToolCallError("agent_rework_member_invalid")
            original_input = original_input["input"]
        task_input = {"input": original_input, "review_feedback": feedback,
                      "logical_reviewer_id": (group["lineage"]["logical_reviewer_id"]
                                              if group.get("lineage") else review["invocation_id"])}
        request = {"action": "agent_rework", **arguments}
        origin = self._origin(caller, request_id, request, namespace="route")
        key = _group_request_key(request_id, "route")
        for successor in self.app.store.groups_for_run(group["run_id"]):
            if (successor.get("lineage") or {}).get("source_group_id") == group["group_id"]:
                if successor["open_request_id"] != key or successor["open_origin"]["request"] != request:
                    raise ToolCallError("agent_rework_conflict")
        def persist():
            successor = self.app.store.group_rework(caller.row, group["group_id"], review["invocation_id"],
                                                    request_id, origin, namespace="route")
            return {"group_id": successor["group_id"]}
        with self.app._lock:
            self.coordination.preflight_admit(caller, "agent_group_send",
                {"agent": role, "input": task_input, "request_id": request_id})
            from ..execution_kernel import EffectClaimConflictError, EffectConflictError
            try:
                opened = caller.kernel_context.effects.execute_once(origin["identity"]["effect_id"],
                    "agent.call.admission", request, persist)
            except EffectClaimConflictError as exc:
                raise ToolCallError("agent_group_admission_unknown") from exc
            except EffectConflictError as exc:
                raise ToolCallError("agent_request_conflict") from exc
        successor = self._get(caller, opened["group_id"])
        admitted = self.coordination.admit(caller, "agent_group_send",
            {"agent": role, "input": task_input, "request_id": request_id}, group_id=successor["group_id"],
            bindings=feedback["bindings"], round=successor["round"], namespace="route", route=dict(arguments))
        return {"group_id": successor["group_id"], "invocation_id": admitted["invocation_id"]}

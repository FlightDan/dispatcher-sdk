"""Unit tests (unittest.TestCase + pytest compatible) for S1-S7 Triad & lifecycle primitives."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import sqlalchemy as sa

from dispatcher_sdk import (
    AgentApp,
    ApplicationSpec,
    BuildCacheMount,
    CallableAgentAdapter,
    ContractError,
    Decision,
    Role,
    Snapshot,
    SupervisionPolicy,
    WorkflowContext,
    WorkflowEngine,
    roles_from_spec,
    step,
    subworkflow,
    testrun_workflow,
    workflow,
)
from dispatcher_sdk.agents.preflight import run_preflight
from dispatcher_sdk.core.budget import BudgetLedger, BudgetSpec
from dispatcher_sdk.core.db import sdk_invocations, sdk_kv_meta, sdk_sessions
from dispatcher_sdk.core.errors import AdapterError, BudgetError


class TriadPrimitivesAndLifecycleTests(unittest.TestCase):
    def test_s1_s2_spec_triad_fields_inline_prompt_text_and_zero_budgets(self) -> None:
        with TemporaryDirectory() as tmp:
            cache_dir = Path(tmp) / "gradle-cache"
            cache_dir.mkdir()
            long_prompt = "You are a ModPort role.\n" * 400  # >8 KiB inline prompt, never treated as Path.is_file()
            raw_spec = {
                "version": 1,
                "defaults": {
                    "runtime": {"name": "bash", "model": "openai/gpt-test"},
                    "session": {"mode": "keyed"},
                    "budget": {"agent_calls": 64, "tokens": None},
                },
                "agents": {
                    "coder": {
                        "prompt_text": long_prompt,
                        "input": {"schema": {"type": "object", "required": ["unit"], "properties": {"unit": {"type": "string"}}}},
                        "output": {
                            "schema": {"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}},
                            "declared": {"report": ".modport/report.json"},
                        },
                        "consumed_artifacts": {"goal": ".modport/in/goal.json"},
                        "produces_git_commit": True,
                        "requires_git_commit": True,
                        "writable_paths": ("src/**", ".modport/report.json"),
                        "forbidden_paths": (".modport/in/**",),
                        "ignored_paths": ("build/**",),
                        "reworkable": True,
                        "session_mode": "keyed",
                        "cache_mounts": [
                            {"source_dir": str(cache_dir), "target_rel": ".cache/gradle", "read_only": True, "strategy": "symlink"}
                        ],
                        "budget": {"agent_calls": 0, "tokens": 0},
                    }
                },
            }
            spec = ApplicationSpec.from_mapping(raw_spec)
            diags = [d for d in run_preflight(spec, check_env=False) if d.severity == "error"]
            self.assertEqual([], diags)

            roles = roles_from_spec(spec)
            coder = roles["coder"]
            self.assertTrue(coder.produces_git_commit)
            self.assertTrue(coder.requires_git_commit)
            self.assertEqual(("src/**", ".modport/report.json"), coder.writable_paths)
            self.assertEqual((".modport/in/**",), coder.forbidden_paths)
            self.assertEqual(("build/**",), coder.ignored_paths)
            self.assertEqual({".modport/in/goal.json"}, set(coder.consumed_artifacts.values()))
            self.assertEqual(1, len(coder.cache_mounts))
            self.assertEqual("symlink", coder.cache_mounts[0].strategy)

            # Inline prompt_text reaches runtime adapter directly.
            seen_prompts: list[str] = []

            def _capture(req, _hp):
                seen_prompts.append(req.prompt)
                return {"ok": True}

            app_spec = ApplicationSpec.from_mapping({
                "schema_version": 1,
                "agents": {"worker": {"runtime": {"name": "callable"}, "prompt_text": long_prompt}},
            })
            with AgentApp(app_spec, state_dir=Path(tmp) / "app-state", adapters={"callable": CallableAgentAdapter(_capture)}) as app:
                self.assertEqual({"ok": True}, app.ask("worker", {"hello": 1}))
            self.assertEqual([long_prompt], seen_prompts)

    def test_s3_s4_zero_budget_run_ledger_and_no_second_supervisor_on_budget_fault(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            eng = WorkflowEngine(root / "s0", enable_dbos=False)
            try:
                ledger = BudgetLedger(eng.db)
                with self.assertRaises(BudgetError) as ctx_calls:
                    ledger.initialize_scope(scope_id="inv-zero-calls", root_run_id="r", configured=BudgetSpec(agent_calls=0))
                self.assertEqual("budget_agent_calls_exhausted", ctx_calls.exception.code)
                with self.assertRaises(BudgetError) as ctx_toks:
                    ledger.initialize_scope(scope_id="inv-zero-toks", root_run_id="r", configured=BudgetSpec(tokens=0))
                self.assertEqual("budget_tokens_exhausted", ctx_toks.exception.code)
            finally:
                eng.close()

            # WorkflowEngine with run-level budget: deterministic @step runs with 0 agent_calls,
            # Role fails immediately on 0 agent_calls, and supervisor is NOT invoked on BudgetError.
            @step(name="prep_step")
            def prep_step(ctx) -> dict:
                return {"ready": True}

            coder = Role("coder")
            supervisor = Role("supervisor")
            sup_calls: list[dict] = []

            @workflow(supervision=SupervisionPolicy(supervisor=supervisor, max_retries=2))
            async def budgeted_wf(ctx: WorkflowContext, req: dict) -> dict:
                p = await prep_step()
                if not req.get("need_agent", True):
                    return p.data
                c = await coder(prep=p)
                return c.data

            # Case 1: agent_calls=0 allows pure @step path, blocks Role path without calling supervisor.
            eng1 = WorkflowEngine(
                root / "wf-zero",
                enable_dbos=False,
                handlers={
                    "coder": lambda ctx, **kw: {"coded": True},
                    "supervisor": lambda inc: (sup_calls.append(inc), Decision.retry())[1],
                },
            )
            try:
                eng1.configure_run_budget("run-step-only", BudgetSpec(agent_calls=0, tokens=100))
                ok_run = eng1.run(budgeted_wf, {"need_agent": False}, run_id="run-step-only")
                self.assertEqual("succeeded", ok_run.status)

                eng1.configure_run_budget("run-zero-agent", BudgetSpec(agent_calls=0, tokens=100))
                fail_run = eng1.run(budgeted_wf, {"need_agent": True}, run_id="run-zero-agent")
                self.assertEqual("failed", fail_run.status)
                self.assertEqual([], sup_calls, "BudgetError must NOT invoke supervisor")
                self.assertEqual(0, eng1.budget.snapshot("run:run-zero-agent")["used"]["agent_calls"])
            finally:
                eng1.close()

            # Case 2: AgentApp path shares cumulative run budget across invocations and reopen.
            app_spec = ApplicationSpec.from_mapping({
                "schema_version": 1,
                "agents": {
                    "coder": {"runtime": {"name": "callable"}, "reworkable": True},
                    "supervisor": {"runtime": {"name": "callable"}, "reworkable": False},
                },
            })
            calls = {"coder": 0, "supervisor": 0}

            def _adp(req, _hp):
                calls[req.agent] += 1
                if req.agent == "coder" and calls["coder"] == 1:
                    raise RuntimeError("transient coder failure")
                return Decision.retry().to_dict() if req.agent == "supervisor" else {"done": True}

            with AgentApp(app_spec, state_dir=root / "wf-app", adapters={"callable": CallableAgentAdapter(_adp)}) as app:
                eng2 = WorkflowEngine(root / "wf-app", agent_app=app, enable_dbos=False)
                try:
                    # 2 calls allowed: coder attempt 1 (charges 1) -> supervisor (charges 2) -> coder retry (3 > 2 -> BudgetError!)
                    eng2.configure_run_budget("run-cap2", BudgetSpec(agent_calls=2, tokens=5000))
                    r2 = eng2.run(budgeted_wf, {"need_agent": True}, run_id="run-cap2")
                    self.assertEqual("failed", r2.status)
                    self.assertEqual({"coder": 1, "supervisor": 1}, calls)
                    self.assertEqual(2, eng2.budget.snapshot("run:run-cap2")["used"]["agent_calls"])
                finally:
                    eng2.close()

    def test_s5_s6_cancel_cascades_invocations_reopen_rejects_cancelled_and_driver_history_persists(self) -> None:
        with TemporaryDirectory() as tmp:
            state_dir = Path(tmp) / "state"
            worker = Role("worker")

            @workflow
            async def simple_wf(ctx: WorkflowContext) -> dict:
                s = await worker()
                return s.data

            eng = WorkflowEngine(state_dir, enable_dbos=False, handlers={"worker": lambda ctx: {"ok": True}})
            try:
                res = eng.run(simple_wf, run_id="r-hist")
                self.assertEqual("succeeded", res.status)
                with eng.db.connect() as conn:
                    raw_hist = conn.execute(
                        sa.select(sdk_kv_meta.c.v).where(
                            sdk_kv_meta.c.namespace == "wf_driver_history",
                            sdk_kv_meta.c.k == "r-hist",
                        )
                    ).scalar_one_or_none()
                self.assertIsNotNone(raw_hist)
                hist = json.loads(raw_hist)
                self.assertEqual(1, hist["driver_epoch"])
                self.assertIsInstance(hist["pid"], int)
                self.assertIsNotNone(hist["acquired_at"])
                self.assertIsNotNone(hist["released_at"])

                # Cross-process / agent_app=None cancel_run cascades cancel_requested=1 to sdk_invocations
                # AND reopen_run rejects status='cancelled'.
                eng.store.create_or_get_run("r-can", simple_wf.name, None)
                now = 1000.0
                with eng.db.begin() as conn:
                    conn.execute(
                        sa.insert(sdk_invocations).values(
                            invocation_id="inv-live-1",
                            request_id="req-live-1",
                            run_id="r-can",
                            agent="worker",
                            state="running",
                            parent_invocation_id=None,
                            session_id="s1",
                            input_json="{}",
                            output_json=None,
                            artifacts_json="{}",
                            error_json=None,
                            metadata_json="{}",
                            cancel_requested=0,
                            deadline=now + 600,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                eng.cancel_run("r-can", reason="user_cancelled")
                with eng.db.connect() as conn:
                    creq = conn.execute(
                        sa.select(sdk_invocations.c.cancel_requested).where(
                            sdk_invocations.c.invocation_id == "inv-live-1"
                        )
                    ).scalar_one()
                self.assertEqual(1, int(creq))
                with self.assertRaisesRegex(ContractError, "cancelled"):
                    eng.reopen_run("r-can", reason="illegal")

                # allow_cancelled_ticket=True permits waiving an individually cancelled research ticket on active run.
                eng.store.create_or_get_run("r-res", simple_wf.name, None)
                eng.store.register_or_invalidate_ticket(
                    run_id="r-res",
                    ticket_id="root/background",
                    scope_path="root",
                    role="background",
                    instance_key=None,
                    kind="role",
                    reworkable=False,
                    owner_loop_key=None,
                    input_digest="bg",
                    input_lineage=[],
                    payload={"args": [], "kwargs": {}},
                )
                eng.store.set_ticket_state("r-res", "root/background", "cancelled")
                snap = eng.store.settle_ticket(
                    run_id="r-res",
                    ticket_id="root/background",
                    rev=1,
                    role="background",
                    instance_key=None,
                    input_digest="bg",
                    input_lineage=[],
                    data={"summary": "imported"},
                    artifacts={},
                    git_commit=None,
                    session_id=None,
                    invocation_id="manual-import",
                    waived=True,
                    allow_cancelled_ticket=True,
                )
                self.assertTrue(snap["waived"])
                self.assertEqual("settled", eng.store.get_ticket("r-res", "root/background")["state"])
            finally:
                eng.close()

    def test_s7_symlink_build_cache_mount_and_mock_testrun_skip(self) -> None:
        with TemporaryDirectory() as tmp:
            cache_src = Path(tmp) / "shared-gradle"
            cache_src.mkdir()
            (cache_src / "marker.txt").write_text("cached-dep\n", encoding="utf-8")

            observed_is_symlink: list[bool] = []

            @step(
                name="compile_with_symlink_cache",
                cache_mounts=lambda: (
                    BuildCacheMount(source_dir=cache_src, target_rel=".cache/gradle", read_only=True, strategy="symlink"),
                ),
            )
            def compile_with_symlink_cache(ctx) -> dict:
                mount_pt = ctx.workspace / ".cache" / "gradle"
                observed_is_symlink.append(mount_pt.is_symlink())
                self.assertEqual("cached-dep\n", (mount_pt / "marker.txt").read_text(encoding="utf-8"))
                return {"ok": True}

            @workflow
            async def cache_wf(ctx: WorkflowContext) -> dict:
                res = await compile_with_symlink_cache()
                return res.data

            eng = WorkflowEngine(Path(tmp) / "wf", enable_dbos=False)
            try:
                out = eng.run(cache_wf, run_id="r-cache")
                self.assertEqual("succeeded", out.status)
                self.assertEqual([True], observed_is_symlink)
                # Shared cache MUST survive workspace wipe untouched!
                self.assertEqual("cached-dep\n", (cache_src / "marker.txt").read_text(encoding="utf-8"))
            finally:
                eng.close()

            # Dry-run with mock_steps=True succeeds even if cache source is absent.
            missing_cache = Path(tmp) / "nonexistent-host-cache"

            @step(
                name="step_with_missing_host_cache",
                output_schema={"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}},
                cache_mounts=[BuildCacheMount(source_dir=missing_cache, target_rel=".cache/missing", read_only=True, strategy="symlink")],
            )
            def step_with_missing_host_cache(ctx) -> dict:
                return {"ok": True}

            @workflow
            async def dry_wf(ctx: WorkflowContext) -> dict:
                s = await step_with_missing_host_cache()
                return s.data

            tr = testrun_workflow(dry_wf, mock_steps=True)
            self.assertEqual("succeeded", tr.status)
            self.assertEqual([], tr.errors)

    def test_s9_reopen_tripped_converge_loop_clears_unapplied_trip_and_converges(self) -> None:
        with TemporaryDirectory() as tmp:
            approve = [False]

            @step(name="draft_s9", reworkable=True)
            def draft_s9(ctx) -> dict:
                return {"rev": ctx.rev}

            @step(name="review_s9")
            def review_s9(ctx, *, candidate: dict) -> Decision:
                del candidate
                if approve[0]:
                    return Decision.ok("fixed")
                allowed = list((ctx.decision_context or {}).get("allowed_rework_targets") or ())
                return Decision.rework(allowed[0]["ticket_id"], instructions="stagnant")

            @workflow
            async def loop_wf(ctx: WorkflowContext) -> dict:
                for turn in ctx.converge("s9_loop", max_rounds=5, max_stagnant_rounds=2):
                    cand = await draft_s9()
                    if await turn.decide(review_s9, candidate=cand):
                        break
                return cand.data

            eng = WorkflowEngine(Path(tmp) / "wf", enable_dbos=False)
            try:
                parked = eng.run(loop_wf, run_id="r-s9", raise_on_park=False)
                self.assertEqual("parked_action_required", parked.status)
                approve[0] = True
                eng.reopen_run("r-s9", reason="operator reset", reset_stage="draft_s9")
                done = eng.run(loop_wf, run_id="r-s9", raise_on_park=False)
                self.assertEqual("succeeded", done.status)
            finally:
                eng.close()

    def test_s10_s11_dependent_rework_preserves_prior_git_tree_and_mailbox_delivery(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            coder = Role("coder_s10", produces_git_commit=True, requires_git_commit=True, reworkable=True, session_mode="keyed")
            reviewer = Role("reviewer_s10")
            feat_seen: list[tuple[int, bool, str]] = []
            rev_round = [0]

            @step(name="seed_s10", produces_git_commit=True)
            def seed_s10(ctx) -> dict:
                (ctx.workspace / "README.md").write_text("seed\n", encoding="utf-8")
                return {"ok": True}

            def coder_fn(ctx, *, unit: str, base: dict, deps: list | None = None) -> dict:
                del base, deps
                if unit == "core":
                    (ctx.workspace / "src/core").mkdir(parents=True, exist_ok=True)
                    (ctx.workspace / "src/core/Core.java").write_text(f"v{ctx.rev}\n", encoding="utf-8")
                else:
                    feat_p = ctx.workspace / "src/feat/Feat.java"
                    core_txt = (ctx.workspace / "src/core/Core.java").read_text(encoding="utf-8").strip()
                    feat_seen.append((ctx.rev, feat_p.is_file(), core_txt))
                    if ctx.rev == 1:
                        feat_p.parent.mkdir(parents=True, exist_ok=True)
                        feat_p.write_text("class Feat {}\n", encoding="utf-8")
                return {"unit": unit}

            def review_fn(ctx, *, feat: dict) -> Decision:
                del feat
                rev_round[0] += 1
                if rev_round[0] == 1:
                    allowed = list((ctx.decision_context or {}).get("allowed_rework_targets") or ())
                    core_tid = next(t["ticket_id"] for t in allowed if t.get("instance_key") == "core")
                    return Decision.rework(core_tid, instructions="bump core to v2")
                self.assertTrue((ctx.workspace / "src/feat/Feat.java").is_file())
                self.assertEqual("v2", (ctx.workspace / "src/core/Core.java").read_text(encoding="utf-8").strip())
                return Decision.ok("converged")

            @workflow
            async def dep_wf(ctx: WorkflowContext) -> dict:
                base = await seed_s10()
                t_core = coder["core"](unit="core", base=base)
                t_feat = coder["feat"](unit="feat", base=base, deps=[t_core])
                for turn in ctx.converge("dep_loop", max_rounds=3):
                    _, f_snap = await ctx.all([t_core, t_feat])
                    if await turn.decide(reviewer, feat=f_snap):
                        break
                return f_snap.data

            eng = WorkflowEngine(root / "wf-s10", enable_dbos=False, handlers={"coder_s10": coder_fn, "reviewer_s10": review_fn})
            try:
                res = eng.run(dep_wf, run_id="r-s10")
                self.assertEqual("succeeded", res.status)
                self.assertEqual([(1, False, "v1"), (2, True, "v2")], feat_seen)
            finally:
                eng.close()

    def test_s12_supervisor_invocation_exposes_submit_decision_tool(self) -> None:
        from dispatcher_sdk.agents.model_client import ModelTurnResponse, ToolCallRequest

        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ws_root = root / "ws-roots"
            ws_root.mkdir()
            seen_tool_names: list[list[str]] = []

            class _SupModelClient:
                def complete_turn(self, messages, tools, *, model: str, **kwargs) -> ModelTurnResponse:
                    del model, kwargs
                    seen_tool_names.append([str(t.get("name") or "") for t in (tools or ())])
                    if messages[-1].get("role") == "user":
                        return ModelTurnResponse(
                            text="",
                            tool_calls=[
                                ToolCallRequest(
                                    id="tc-sup-retry",
                                    name="submit_decision",
                                    arguments={"action": "retry", "reason": "transient fault"},
                                )
                            ],
                            input_tokens=20,
                            output_tokens=10,
                        )
                    return ModelTurnResponse(text="", tool_calls=[], input_tokens=10, output_tokens=5)

            app_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "bash", "model": "openai/gpt-test"}},
                "agents": {
                    "supervisor": {
                        "prompt_text": "Supervise branch faults and call submit_decision.",
                        "tools": {"shell": False},
                        "reworkable": False,
                        "session_mode": "keyed",
                    }
                },
            })
            sup_client = _SupModelClient()
            app = AgentApp(
                app_spec,
                state_dir=root / "app-state",
                base_dir=root,
                workspace_roots=[ws_root],
                model_client=sup_client,
            )
            sup_role = roles_from_spec(app_spec)["supervisor"]
            attempts = [0]

            @step(name="flaky_s12")
            def flaky_s12(ctx) -> dict:
                del ctx
                attempts[0] += 1
                if attempts[0] == 1:
                    raise RuntimeError("transient step error")
                return {"ok": True}

            @workflow(supervision=SupervisionPolicy(supervisor=sup_role, max_retries=2))
            async def sup_wf(ctx: WorkflowContext) -> dict:
                del ctx
                res = await flaky_s12()
                return res.data

            eng = WorkflowEngine(app.state_dir, agent_app=app, enable_dbos=True)
            try:
                res = eng.run(sup_wf, run_id="r-s12")
                self.assertEqual("succeeded", res.status, res.error)
                self.assertEqual(2, attempts[0])
                self.assertTrue(seen_tool_names)
                self.assertIn("submit_decision", seen_tool_names[0])
            finally:
                eng.close()
                app.close()

    def test_s13_large_snapshot_fanin_and_git_changed_paths_stay_under_db_handle_limit(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ws_root = root / "ws-roots"
            ws_root.mkdir()
            subwf_checked: list[tuple[int, int]] = []
            worker_checked: list[tuple[bool, int]] = []
            reviewer_checked: list[tuple[int, bool]] = []

            @step(name="big_data_a_s13")
            def big_data_a(ctx) -> dict:
                del ctx
                return {"items": [f"entry-{i:04d}-payload" for i in range(600)]}

            @step(name="big_git_b_s13", produces_git_commit=True)
            def big_git_b(ctx) -> dict:
                for idx in range(400):
                    fp = ctx.workspace / "src" / f"File_{idx:03d}.java"
                    fp.parent.mkdir(parents=True, exist_ok=True)
                    fp.write_text(f"class File_{idx:03d} {{}}\n", encoding="utf-8")
                return {"items": [f"git-{i:04d}-payload" for i in range(500)]}

            @step(name="big_git_paths_only_s13", produces_git_commit=True)
            def big_git_paths_only(ctx) -> dict:
                for idx in range(400):
                    fp = ctx.workspace / "pkg" / f"Pkg_{idx:03d}.java"
                    fp.parent.mkdir(parents=True, exist_ok=True)
                    fp.write_text(f"class Pkg_{idx:03d} {{}}\n", encoding="utf-8")
                return {"count": 400}

            def _callable_exec(req, _hp):
                if req.agent == "worker":
                    full_p = Path(req.workspace) / ".sdk/inputs/full-input.json"
                    full_doc = json.loads(full_p.read_text(encoding="utf-8"))
                    worker_checked.append((
                        req.input.get("_sdk_full_input_artifact") == ".sdk/inputs/full-input.json",
                        len(full_doc["a"]["data"]["items"]),
                    ))
                    return {"ok": True}
                if req.agent == "reviewer":
                    gc = req.input["candidate"]["git_commit"]
                    reviewer_checked.append((int(gc["changed_path_count"]), bool(gc["changed_paths_truncated"])))
                    self.assertLessEqual(len(gc["changed_paths"]), 24)
                    return Decision.ok("looks good").to_dict()
                raise AssertionError(f"unexpected role {req.agent!r}")

            app_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "callable"}},
                "agents": {
                    "worker": {"requires_git_commit": True, "reworkable": True, "session_mode": "keyed"},
                    "reviewer": {"requires_git_commit": False, "reworkable": False, "session_mode": "new"},
                },
            })
            app = AgentApp(
                app_spec,
                state_dir=root / "app-s13",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(_callable_exec)},
            )
            roles = roles_from_spec(app_spec)
            worker_role = roles["worker"]
            reviewer_role = roles["reviewer"]

            @subworkflow
            async def s13_sub(ctx: WorkflowContext, a: Any, b: Any, c: Any) -> dict:
                self.assertIsInstance(a, Snapshot)
                self.assertIsInstance(b, Snapshot)
                self.assertIsInstance(c, Snapshot)
                assert b.git_commit is not None
                subwf_checked.append((len(a.data["items"]), len(b.git_commit.changed_paths)))
                w_snap = await worker_role(a=a, b=b)
                for turn in ctx.converge("s13_loop", max_rounds=2):
                    if await turn.decide(reviewer_role, candidate=c):
                        break
                return {"worker_ok": bool(w_snap.data["ok"])}

            @workflow
            async def s13_wf(ctx: WorkflowContext) -> dict:
                a = await big_data_a()
                b = await big_git_b()
                c = await big_git_paths_only()
                sub = await s13_sub(a, b, c)
                return sub.data

            eng = WorkflowEngine(app.state_dir, agent_app=app, enable_dbos=False)
            try:
                res = eng.run(s13_wf, run_id="r-s13")
                self.assertEqual("succeeded", res.status, res.error)
                self.assertTrue(subwf_checked)
                self.assertEqual({(600, 400)}, set(subwf_checked))
                self.assertEqual([(True, 600)], worker_checked)
                self.assertEqual([(400, True)], reviewer_checked)
            finally:
                eng.close()
                app.close()

    def test_s14_converge_supervisor_rework_honors_loop_max_rounds_and_preserves_nonconflicting_cleanup_fixes(self) -> None:
        from dispatcher_sdk.core.db import wf_converge_loops, wf_tickets

        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ws_root = root / "ws-roots"
            ws_root.mkdir()
            counts = {"coder_core": 0, "code_cleanup": 0, "target_build": 0, "supervisor": 0, "reviewer": 0}
            cleanup_saw: list[tuple[str, bool, str, bool]] = []
            build_saw: list[tuple[str, str, bool, str]] = []

            @step(name="target_build_s14", requires_git_commit=True, reworkable=True)
            def target_build(ctx, cleanup, **_kw) -> dict:
                del cleanup
                counts["target_build"] += 1
                ws = ctx.workspace
                at_text = (ws / "META-INF/at.cfg").read_text(encoding="utf-8")
                shared_text = (ws / "Shared.java").read_text(encoding="utf-8")
                core_text = (ws / "CoreHelper.java").read_text(encoding="utf-8")
                legacy_exists = (ws / "legacy/RemoveMe.txt").exists()
                build_saw.append((at_text, shared_text, legacy_exists, core_text))
                if at_text != "fixed_at":
                    raise RuntimeError("missing AT")
                if core_text == "helper-v1":
                    raise RuntimeError("core helper broken round 2")
                if core_text == "helper-v2":
                    self.assertFalse(legacy_exists)
                    self.assertEqual("core-v2", shared_text)
                    self.assertEqual("cleanup-extra-v3", (ws / "CleanupExtra.java").read_text(encoding="utf-8"))
                    raise RuntimeError("core helper still broken round 3")
                self.assertEqual("helper-ok", core_text)
                self.assertFalse(legacy_exists)
                self.assertEqual("core-v3", shared_text)
                self.assertEqual("cleanup-extra-v3", (ws / "CleanupExtra.java").read_text(encoding="utf-8"))
                return {"built": True, "at": at_text, "core": core_text}

            def _callable(req, _hp):
                ws = Path(req.workspace)
                if req.agent == "coder_core":
                    counts["coder_core"] += 1
                    n = counts["coder_core"]
                    (ws / "Shared.java").write_text(f"core-v{n}", encoding="utf-8")
                    (ws / "CoreHelper.java").write_text("helper-ok" if n >= 3 else f"helper-v{n}", encoding="utf-8")
                    if n == 1:
                        (ws / "legacy").mkdir(parents=True, exist_ok=True)
                        (ws / "legacy/RemoveMe.txt").write_text("legacy", encoding="utf-8")
                    return {"core_rev": n}
                if req.agent == "code_cleanup":
                    counts["code_cleanup"] += 1
                    n = counts["code_cleanup"]
                    if n == 1:
                        (ws / "META-INF").mkdir(parents=True, exist_ok=True)
                        (ws / "META-INF/at.cfg").write_text("broken_at", encoding="utf-8")
                    elif n == 2:
                        (ws / "META-INF/at.cfg").write_text("fixed_at", encoding="utf-8")
                        (ws / "Shared.java").write_text("cleanup-v2", encoding="utf-8")
                        (ws / "legacy/RemoveMe.txt").unlink(missing_ok=True)
                    else:
                        at_cur = (ws / "META-INF/at.cfg").read_text(encoding="utf-8")
                        shared_cur = (ws / "Shared.java").read_text(encoding="utf-8")
                        legacy_cur = (ws / "legacy/RemoveMe.txt").exists()
                        extra_cur = (ws / "CleanupExtra.java").exists()
                        cleanup_saw.append((at_cur, legacy_cur, shared_cur, extra_cur))
                        if n == 3:
                            (ws / "CleanupExtra.java").write_text("cleanup-extra-v3", encoding="utf-8")
                    return {"cleanup_rev": n}
                if req.agent == "supervisor":
                    counts["supervisor"] += 1
                    err_msg = str((req.input.get("error") or {}).get("message") or "")
                    by_role = {t["role"]: t["ticket_id"] for t in req.input["allowed_rework_targets"]}
                    target = by_role["code_cleanup"] if "missing AT" in err_msg else by_role["coder_core"]
                    return Decision.rework(target, reason=f"rework: {err_msg}").to_dict()
                if req.agent == "reviewer":
                    counts["reviewer"] += 1
                    return Decision.ok("green").to_dict()
                raise AssertionError(f"unexpected role {req.agent!r}")

            app_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "callable"}},
                "agents": {
                    "coder_core": {"produces_git_commit": True, "reworkable": True, "session_mode": "keyed"},
                    "code_cleanup": {
                        "requires_git_commit": True,
                        "produces_git_commit": True,
                        "reworkable": True,
                        "session_mode": "keyed",
                    },
                    "supervisor": {"reworkable": False, "session_mode": "keyed"},
                    "reviewer": {"reworkable": False, "session_mode": "new"},
                },
            })
            app = AgentApp(
                app_spec,
                state_dir=root / "app-s14a",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(_callable)},
            )
            roles = roles_from_spec(app_spec)
            coder_core = roles["coder_core"]
            code_cleanup = roles["code_cleanup"]
            supervisor_role = roles["supervisor"]
            reviewer_role = roles["reviewer"]

            @workflow(supervision=SupervisionPolicy(supervisor=supervisor_role, max_retries=2))
            async def s14_wf(ctx: WorkflowContext) -> dict:
                core = await coder_core(task="core")
                for turn in ctx.converge("development_convergence", max_rounds=6, max_rounds_per_target=5):
                    cleaned = await code_cleanup(core=core, base_commit=core)
                    built = await target_build(cleanup=cleaned, base_commit=cleaned)
                    if await turn.decide(reviewer_role, candidate=built):
                        return built.data
                raise AssertionError("unreachable")

            eng = WorkflowEngine(
                app.state_dir,
                agent_app=app,
                enable_dbos=False,
            )
            try:
                res = eng.run(s14_wf, run_id="r-s14a")
                self.assertEqual("succeeded", res.status, res.error)
                self.assertEqual({"built": True, "at": "fixed_at", "core": "helper-ok"}, res.value)
                self.assertEqual(3, counts["supervisor"], "expected 3 reworks (> max_retries=2) to converge")
                self.assertEqual(4, counts["target_build"])
                self.assertEqual(
                    [
                        ("fixed_at", False, "core-v2", False),
                        ("fixed_at", False, "core-v3", True),
                    ],
                    cleanup_saw,
                )
            finally:
                eng.close()
                app.close()

            # Part B: exhausting converge max_rounds on supervisor rework parks cleanly instead of failing.
            counts_b = {"coder_core": 0, "target_build": 0, "supervisor": 0}

            @step(name="target_build_s14_park", requires_git_commit=True, reworkable=True)
            def target_build_park(ctx, core, **_kw) -> dict:
                del ctx, core
                counts_b["target_build"] += 1
                raise RuntimeError(f"persistent failure #{counts_b['target_build']}")

            def _callable_b(req, _hp):
                ws = Path(req.workspace)
                if req.agent == "coder_core":
                    counts_b["coder_core"] += 1
                    (ws / "Main.java").write_text(f"rev-{counts_b['coder_core']}", encoding="utf-8")
                    return {"core_rev": counts_b["coder_core"]}
                if req.agent == "supervisor":
                    counts_b["supervisor"] += 1
                    by_role = {t["role"]: t["ticket_id"] for t in req.input["allowed_rework_targets"]}
                    return Decision.rework(by_role["coder_core"], reason="retry upstream").to_dict()
                raise AssertionError(f"unexpected role {req.agent!r}")

            app_spec_b = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "callable"}},
                "agents": {
                    "coder_core": {"produces_git_commit": True, "reworkable": True, "session_mode": "keyed"},
                    "supervisor": {"reworkable": False, "session_mode": "keyed"},
                    "reviewer": {"reworkable": False, "session_mode": "new"},
                },
            })
            app_b = AgentApp(
                app_spec_b,
                state_dir=root / "app-s14b",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(_callable_b)},
            )
            roles_b = roles_from_spec(app_spec_b)

            @workflow(supervision=SupervisionPolicy(supervisor=roles_b["supervisor"], max_retries=10))
            async def s14_park_wf(ctx: WorkflowContext) -> dict:
                for turn in ctx.converge("development_convergence", max_rounds=3):
                    core = await roles_b["coder_core"](task="core")
                    built = await target_build_park(core=core, base_commit=core)
                    if await turn.decide(roles_b["reviewer"], candidate=built):
                        return built.data
                raise AssertionError("unreachable")

            eng_b = WorkflowEngine(
                app_b.state_dir,
                agent_app=app_b,
                enable_dbos=False,
            )
            try:
                res_b = eng_b.run(s14_park_wf, run_id="r-s14b")
                self.assertEqual("parked_action_required", res_b.status, res_b.error)
                self.assertEqual(3, counts_b["target_build"])
                self.assertEqual(3, counts_b["supervisor"])
                with eng_b.store.transaction(read_only=True) as conn:
                    loop_row = conn.execute(
                        sa.select(wf_converge_loops).where(wf_converge_loops.c.run_id == "r-s14b")
                    ).mappings().one()
                    self.assertEqual("tripped", loop_row["state"])
                    park_tickets = conn.execute(
                        sa.select(wf_tickets).where(
                            wf_tickets.c.run_id == "r-s14b",
                            wf_tickets.c.role == "target_build_s14_park",
                        )
                    ).mappings().all()
                    self.assertTrue(park_tickets)
                    self.assertEqual("parked", park_tickets[-1]["state"])
            finally:
                eng_b.close()
                app_b.close()

            # Part C: Decision.retry inside ctx.converge ignores rework rounds and still honors sup.max_retries.
            sup_c_actions: list[str] = []
            c_builds = {"n": 0}

            @step(name="target_build_s14_retry_cap", requires_git_commit=True, reworkable=True)
            def target_build_retry_cap(ctx, core, **_kw) -> dict:
                del ctx, core
                c_builds["n"] += 1
                raise RuntimeError(f"retry-cap failure #{c_builds['n']}")

            def _callable_c(req, _hp):
                ws = Path(req.workspace)
                if req.agent == "coder_core":
                    (ws / "Main.java").write_text("rev-c", encoding="utf-8")
                    return {"ok": True}
                if req.agent == "supervisor":
                    if len(sup_c_actions) == 0:
                        sup_c_actions.append("rework")
                        by_role = {t["role"]: t["ticket_id"] for t in req.input["allowed_rework_targets"]}
                        return Decision.rework(by_role["coder_core"], reason="initial rework").to_dict()
                    sup_c_actions.append("retry")
                    return Decision.retry(reason="retry build").to_dict()
                raise AssertionError(f"unexpected role {req.agent!r}")

            app_c = AgentApp(
                app_spec_b,
                state_dir=root / "app-s14c",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(_callable_c)},
            )
            roles_c = roles_from_spec(app_spec_b)

            @workflow(supervision=SupervisionPolicy(supervisor=roles_c["supervisor"], max_retries=1))
            async def s14_retry_cap_wf(ctx: WorkflowContext) -> dict:
                for turn in ctx.converge("development_convergence", max_rounds=6):
                    core = await roles_c["coder_core"](task="core")
                    built = await target_build_retry_cap(core=core, base_commit=core)
                    if await turn.decide(roles_c["reviewer"], candidate=built):
                        return built.data
                raise AssertionError("unreachable")

            eng_c = WorkflowEngine(app_c.state_dir, agent_app=app_c, enable_dbos=False)
            try:
                res_c = eng_c.run(s14_retry_cap_wf, run_id="r-s14c")
                self.assertEqual("parked_action_required", res_c.status, res_c.error)
                # Build 1 -> rework (not counted against max_retries=1), Build 2 -> retry #1, Build 3 -> escalate.
                self.assertEqual(["rework", "retry", "retry"], sup_c_actions)
                self.assertEqual(3, c_builds["n"])
                with eng_c.store.transaction(read_only=True) as conn:
                    decs = conn.execute(
                        sa.select(wf_tickets).where(
                            wf_tickets.c.run_id == "r-s14c",
                            wf_tickets.c.role == "target_build_s14_retry_cap",
                        )
                    ).mappings().all()
                    self.assertEqual("parked", decs[-1]["state"])
            finally:
                eng_c.close()
                app_c.close()

    def test_s15_crash_recovery_terminates_inflight_adopts_completed_and_rolls_back_wiped_session(self) -> None:
        from unittest.mock import patch
        from dispatcher_sdk.agents.model_client import ModelTurnResponse, ToolCallRequest
        from dispatcher_sdk.core.db import wf_tickets
        from dispatcher_sdk.core.errors import canonical_json
        from dispatcher_sdk.workflows._run_lease import acquire_run_lease, release_run_lease
        from dispatcher_sdk.workflows._supervision import reconcile_interrupted_tickets

        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            ws_root = root / "ws-roots"
            ws_root.mkdir()

            # Part A: Ephemeral failure wipes workspace AND rolls back sdk_sessions; committed rework keeps history.
            coder_calls = 0
            reviewer_calls = 0
            coder_seen: list[tuple[int, list[str], str]] = []

            import sys
            from dispatcher_sdk.agents.files import FileTools

            use_file_tools = FileTools._supported()

            def _write_call(tc_id: str, rel_path: str, content: str) -> ToolCallRequest:
                if use_file_tools:
                    return ToolCallRequest(
                        id=tc_id,
                        name="file_write",
                        arguments={"path": rel_path, "content": content},
                    )
                cmd = (
                    f'"{sys.executable}" -c "import pathlib; '
                    f"p = pathlib.Path({rel_path!r}); "
                    "p.parent.mkdir(parents=True, exist_ok=True); "
                    f"p.write_text({content!r}, encoding='utf-8')\""
                )
                return ToolCallRequest(id=tc_id, name="bash", arguments={"command": cmd})

            class _S15ModelClient:
                def complete_turn(self, messages, tools, *, model: str, **kwargs) -> ModelTurnResponse:
                    nonlocal coder_calls, reviewer_calls
                    del tools, model, kwargs
                    sys_msg = str(messages[0].get("content") or "")
                    last_role = messages[-1].get("role")
                    if "You supervise S15." in sys_msg:
                        if last_role == "user":
                            return ModelTurnResponse(
                                text="",
                                tool_calls=[
                                    ToolCallRequest(
                                        id="tc-sup-retry",
                                        name="submit_decision",
                                        arguments={"action": "retry", "reason": "fix writable_paths"},
                                    )
                                ],
                                input_tokens=10,
                                output_tokens=5,
                            )
                        return ModelTurnResponse(text="", tool_calls=[], input_tokens=5, output_tokens=5)
                    if "You review S15." in sys_msg:
                        if last_role == "user":
                            reviewer_calls += 1
                            if reviewer_calls == 1:
                                return ModelTurnResponse(
                                    text="",
                                    tool_calls=[
                                        ToolCallRequest(
                                            id="tc-rev-rework",
                                            name="submit_decision",
                                            arguments={"action": "rework", "target": "coder_s15", "reason": "add B.java"},
                                        )
                                    ],
                                    input_tokens=10,
                                    output_tokens=5,
                                )
                            return ModelTurnResponse(
                                text="",
                                tool_calls=[
                                    ToolCallRequest(
                                        id="tc-rev-ok",
                                        name="submit_decision",
                                        arguments={"action": "ok", "reason": "verified"},
                                    )
                                ],
                                input_tokens=10,
                                output_tokens=5,
                            )
                        return ModelTurnResponse(text="", tool_calls=[], input_tokens=5, output_tokens=5)
                    if "You code S15." in sys_msg:
                        if last_role == "user":
                            coder_calls += 1
                            coder_seen.append((
                                coder_calls,
                                [str(m.get("role")) for m in messages],
                                json.dumps(messages, ensure_ascii=False),
                            ))
                            if coder_calls == 1:
                                return ModelTurnResponse(
                                    text="",
                                    tool_calls=[
                                        _write_call("tc-a-bad1", "src/owned/A.java", "class A {}\n"),
                                        _write_call("tc-a-bad2", "src/other/Bad.java", "class Bad {}\n"),
                                    ],
                                    input_tokens=20,
                                    output_tokens=10,
                                )
                            if coder_calls == 2:
                                return ModelTurnResponse(
                                    text="",
                                    tool_calls=[
                                        _write_call("tc-a-good", "src/owned/A.java", "class A { int ok = 1; }\n"),
                                    ],
                                    input_tokens=20,
                                    output_tokens=10,
                                )
                            return ModelTurnResponse(
                                text="",
                                tool_calls=[
                                    _write_call("tc-b-good", "src/owned/B.java", "class B {}\n"),
                                ],
                                input_tokens=20,
                                output_tokens=10,
                            )
                        return ModelTurnResponse(text='{"done": true}', tool_calls=[], input_tokens=10, output_tokens=5)
                    raise AssertionError(f"unexpected prompt: {sys_msg[:80]!r}")

            app_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "bash", "model": "openai/gpt-test"}},
                "agents": {
                    "coder_s15": {
                        "prompt_text": "You code S15.",
                        "files": {"mode": "tools", "read": ["."], "write": ["."]},
                        "tools": {"shell": not use_file_tools},
                        "produces_git_commit": True,
                        "reworkable": True,
                        "session_mode": "keyed",
                        "writable_paths": ["src/owned/**"],
                    },
                    "reviewer_s15": {
                        "prompt_text": "You review S15.",
                        "tools": {"shell": False},
                        "reworkable": False,
                        "session_mode": "new",
                    },
                    "supervisor_s15": {
                        "prompt_text": "You supervise S15.",
                        "tools": {"shell": False},
                        "reworkable": False,
                        "session_mode": "keyed",
                    },
                },
            })
            app = AgentApp(
                app_spec,
                state_dir=root / "app-s15a",
                base_dir=root,
                workspace_roots=[ws_root],
                model_client=_S15ModelClient(),
            )
            roles = roles_from_spec(app_spec)

            @workflow(supervision=SupervisionPolicy(supervisor=roles["supervisor_s15"], max_retries=2))
            async def s15_a_wf(ctx: WorkflowContext) -> dict:
                c = await roles["coder_s15"](task="code")
                for turn in ctx.converge("gate_s15", max_rounds=3):
                    if await turn.decide(roles["reviewer_s15"], candidate=c):
                        break
                return {"coder_calls": coder_calls}

            eng = WorkflowEngine(app.state_dir, agent_app=app, enable_dbos=False)
            try:
                res = eng.run(s15_a_wf, run_id="r-s15a")
                self.assertEqual("succeeded", res.status, res.error)
                self.assertEqual(3, coder_calls)
                # Attempt 2 must NOT carry stale assistant/tool messages from wiped attempt 1.
                self.assertEqual(["system", "user"], coder_seen[1][1])
                self.assertNotIn("Bad.java", coder_seen[1][2])
                # Attempt 3 (committed rework) MUST retain settled attempt 2 history without Bad.java.
                self.assertGreater(len(coder_seen[2][1]), 2)
                self.assertIn("src/owned/A.java", coder_seen[2][2])
                self.assertNotIn("Bad.java", coder_seen[2][2])
                with app.db.connect() as conn:
                    meta_row = conn.execute(
                        sa.select(sdk_sessions.c.metadata_json).where(
                            sdk_sessions.c.session_key.like("%coder_s15%")
                        )
                    ).scalar_one()
                    self.assertNotIn("inv_base", meta_row or {})
                    self.assertNotIn("round_base", meta_row or {})
            finally:
                eng.close()
                app.close()

            # Part B: reconcile_interrupted_tickets terminates interrupted queued/running invocations.
            app_b_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "callable"}},
                "agents": {
                    "coder_b": {"produces_git_commit": True, "reworkable": True, "session_mode": "keyed"},
                },
            })
            app_b = AgentApp(
                app_b_spec,
                state_dir=root / "app-s15b",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(lambda req, hp: {"ok": True})},
            )
            eng_b = WorkflowEngine(app_b.state_dir, agent_app=app_b, enable_dbos=False)
            try:
                eng_b.store.create_or_get_run("r-s15b", "wf_b", None)
                lease = acquire_run_lease(
                    eng_b.store,
                    "r-s15b",
                    "drv-b",
                    request_json=canonical_json(None),
                    ttl=60.0,
                )
                self.assertIsNotNone(lease)
                assert lease is not None
                try:
                    with eng_b.store.using_lease(lease):
                        eng_b.store.register_or_invalidate_ticket(
                            run_id="r-s15b",
                            ticket_id="root/coder_b",
                            scope_path="root",
                            role="coder_b",
                            instance_key=None,
                            kind="role",
                            reworkable=True,
                            owner_loop_key=None,
                            input_digest="d1",
                            input_lineage=[],
                            payload={"args": [], "kwargs": {}},
                        )
                        eng_b.store.set_ticket_state("r-s15b", "root/coder_b", "running")
                        with patch("dispatcher_sdk.agents.app.enqueue_invocation_isolated", return_value=None):
                            inv_q = app_b.invoke("coder_b", {"step": "q"}, root_run_id="r-s15b", session_key="s-b-q")
                            inv_r = app_b.invoke("coder_b", {"step": "r"}, root_run_id="r-s15b", session_key="s-b-r")
                        app_b._update_invocation_state(inv_r.invocation_id, "running")
                        reconcile_interrupted_tickets(eng_b, "r-s15b")
                        self.assertEqual("parked_action_required", eng_b.store.get_run("r-s15b")["status"])
                        self.assertEqual("running", eng_b.store.get_ticket("r-s15b", "root/coder_b")["state"])
                        self.assertEqual("cancelled", (app_b.get_invocation(inv_q.invocation_id) or {}).get("state"))
                        self.assertEqual("running", app_b.get_invocation(inv_r.invocation_id)["state"])
                        self.assertTrue(app_b.get_invocation(inv_r.invocation_id)["cancel_requested"])
                finally:
                    release_run_lease(eng_b.store, lease)
            finally:
                eng_b.close()
                app_b.close()

            # Part C: execute_ticket adopts completed invocation with settlement without double execution/budget charge.
            c_calls = {"n": 0}

            def _callable_c(req, _hp):
                c_calls["n"] += 1
                (Path(req.workspace) / "Adopted.java").write_text("class Adopted {}\n", encoding="utf-8")
                return {"adopted": True, "call": c_calls["n"]}

            app_c_spec = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "callable"}},
                "agents": {
                    "coder_c": {"produces_git_commit": True, "reworkable": True, "session_mode": "keyed"},
                },
            })
            app_c = AgentApp(
                app_c_spec,
                state_dir=root / "app-s15c",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"callable": CallableAgentAdapter(_callable_c)},
            )
            roles_c = roles_from_spec(app_c_spec)

            @workflow
            async def s15_c_wf(ctx: WorkflowContext) -> dict:
                c = await roles_c["coder_c"](task="adopt")
                return c.data

            eng_c1 = WorkflowEngine(app_c.state_dir, agent_app=app_c, enable_dbos=False)
            eng_c1.configure_run_budget("r-s15c", BudgetSpec(agent_calls=1, tokens=100_000))
            try:
                with (
                    patch.object(eng_c1.store, "settle_ticket", side_effect=RuntimeError("crash before settle")),
                    patch("dispatcher_sdk.workflows.engine.handle_branch_fault", side_effect=KeyboardInterrupt),
                ):
                    with self.assertRaises(KeyboardInterrupt):
                        eng_c1.run(s15_c_wf, run_id="r-s15c")
                self.assertEqual(1, c_calls["n"])
            finally:
                eng_c1.close()

            eng_c2 = WorkflowEngine(app_c.state_dir, agent_app=app_c, enable_dbos=False)
            try:
                res_c = eng_c2.run(s15_c_wf, run_id="r-s15c")
                self.assertEqual("succeeded", res_c.status, res_c.error)
                self.assertEqual({"adopted": True, "call": 1}, res_c.value)
                self.assertEqual(1, c_calls["n"])
                self.assertEqual(1, eng_c2.budget.snapshot("run:r-s15c")["used"]["agent_calls"])
            finally:
                eng_c2.close()
                app_c.close()

    def test_s16_keyed_prompt_refresh_escalation_audit_and_reopen_headroom(self) -> None:
        from dispatcher_sdk import BashHarnessAdapter
        from dispatcher_sdk.agents.model_client import ModelTurnResponse

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws_root = root / "ws-root"
            ws_root.mkdir(parents=True, exist_ok=True)

            # Part A: BashHarnessAdapter refreshes messages[0] system prompt on resumed keyed sessions.
            seen_sys: list[str] = []

            class _PromptInspectClient:
                def complete_turn(self, messages, tools, **_kw) -> ModelTurnResponse:
                    del tools
                    seen_sys.append(str(messages[0]["content"]))
                    return ModelTurnResponse(text='{"done": true}', tool_calls=[], input_tokens=5, output_tokens=5)

            spec_v1 = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "bash", "model": "mock/test-model"}},
                "agents": {
                    "worker": {
                        "prompt_text": "PROMPT_V1_SKILL",
                        "tools": {"shell": False},
                        "session_mode": "keyed",
                    }
                },
            })
            app1 = AgentApp(
                spec_v1,
                state_dir=root / "app-p",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"bash": BashHarnessAdapter(model_client=_PromptInspectClient())},
            )
            try:
                (ws_root / "u1").mkdir(parents=True, exist_ok=True)
                app1.invoke("worker", {"turn": 1}, session_key="shared-sess", workspace=ws_root / "u1").wait(timeout=10.0)
            finally:
                app1.close()

            spec_v2 = ApplicationSpec.from_mapping({
                "version": 1,
                "defaults": {"runtime": {"name": "bash", "model": "mock/test-model"}},
                "agents": {
                    "worker": {
                        "prompt_text": "PROMPT_V2_UPGRADED_SKILL",
                        "tools": {"shell": False},
                        "session_mode": "keyed",
                    }
                },
            })
            app2 = AgentApp(
                spec_v2,
                state_dir=root / "app-p",
                base_dir=root,
                workspace_roots=[ws_root],
                adapters={"bash": BashHarnessAdapter(model_client=_PromptInspectClient())},
            )
            try:
                app2.invoke("worker", {"turn": 2}, session_key="shared-sess", workspace=ws_root / "u1").wait(timeout=10.0)
            finally:
                app2.close()
            self.assertEqual(2, len(seen_sys))
            self.assertIn("PROMPT_V1_SKILL", seen_sys[0])
            self.assertEqual(seen_sys[0], seen_sys[1])

            # Part B: Senior escalation_supervisor + incident_enricher intercepts premature escalate
            # and overrides misrouting into Decision.rework, while still parking if confirmed.
            audit_seen: list[dict] = []
            u2_rework_seen = [0]

            @step(name="draft_s16", reworkable=True)
            def draft_s16(ctx) -> dict:
                if ctx.instance_key == "u2" and ctx.rework_feedback:
                    u2_rework_seen[0] += 1
                    return {"fixed": True}
                return {"fixed": False}

            @step(name="gate_s16")
            def gate_s16(ctx, *, u1: dict, u2: dict) -> dict:
                del ctx, u1
                u2_doc = u2.data if hasattr(u2, "data") else u2
                if not u2_doc.get("fixed"):
                    raise RuntimeError("error in src/u2/Broken.java:10")
                return {"passed": True}

            def sup_s16(_incident: dict) -> Decision:
                return Decision.escalate(reason="junior supervisor missed unit owner")

            def audit_s16(incident: dict) -> Decision:
                audit_seen.append(incident)
                allowed = incident["allowed_rework_targets"]
                u2_tid = next(t["ticket_id"] for t in allowed if t.get("instance_key") == "u2")
                return Decision.rework(u2_tid, instructions="fix u2 based on owner_hint")

            @step(name="reviewer_s16")
            def reviewer_s16(ctx, *, gate: dict) -> Decision:
                del ctx, gate
                return Decision.ok("verified")

            @workflow(
                supervision=SupervisionPolicy(
                    supervisor=sup_s16,
                    max_retries=2,
                    escalation_supervisor=audit_s16,
                    escalation_trigger=lambda ctx: "custom_escalation" if ctx["proposed_decision"]["action"] == "escalate" else None,
                    incident_enricher=lambda e, r, inc: {"owner_hint": "u2", "saw_err": inc["error"]["message"]},
                )
            )
            async def wf_audit_override(ctx: WorkflowContext) -> dict:
                for turn in ctx.converge("conv_s16", max_rounds=4, max_stagnant_rounds=2):
                    u1_t = draft_s16["u1"]()
                    u2_t = draft_s16["u2"]()
                    await ctx.all([u1_t, u2_t])
                    g_t = await gate_s16(u1=u1_t, u2=u2_t)
                    if await turn.decide(reviewer_s16, gate=g_t):
                        break
                return g_t.data

            eng_ov = WorkflowEngine(root / "wf-s16-ov", enable_dbos=False)
            try:
                res_ov = eng_ov.run(wf_audit_override, run_id="r-s16-ov", raise_on_park=False)
                self.assertEqual("succeeded", res_ov.status, res_ov.error)
                self.assertEqual(1, u2_rework_seen[0])
                self.assertEqual(1, len(audit_seen))
                self.assertEqual("escalation_audit", audit_seen[0]["kind"])
                self.assertEqual("custom_escalation", audit_seen[0]["audit_trigger"])
                self.assertEqual("u2", audit_seen[0]["owner_hint"])
            finally:
                eng_ov.close()

            # Part C: Confirmed escalate parks with senior_escalation_audit report,
            # and reopen_run resets stagnation and adds max_rounds headroom.
            confirm_mode = [True]

            @step(name="build_s16c")
            def build_s16c(ctx, *, u1: dict) -> dict:
                del ctx
                u1_doc = u1.data if hasattr(u1, "data") else u1
                if not u1_doc.get("fixed"):
                    raise RuntimeError("persistent build fault")
                return {"passed": True}

            @step(name="work_s16c", reworkable=True)
            def work_s16c(ctx) -> dict:
                return {"fixed": bool(ctx.rework_feedback and not confirm_mode[0])}

            def audit_s16c(incident: dict) -> Decision:
                if confirm_mode[0]:
                    return Decision.escalate(reason="confirmed unresolvable until operator action", report={"audited": True})
                allowed = incident["allowed_rework_targets"]
                return Decision.rework(allowed[0]["ticket_id"], instructions="rework after reopen")

            @workflow(
                supervision=SupervisionPolicy(
                    supervisor=sup_s16,
                    max_retries=2,
                    escalation_supervisor=audit_s16c,
                )
            )
            async def wf_audit_confirm_reopen(ctx: WorkflowContext) -> dict:
                for turn in ctx.converge("conv_s16c", max_rounds=3, max_stagnant_rounds=2):
                    w = await work_s16c()
                    b = await build_s16c(u1=w)
                    if await turn.decide(reviewer_s16, gate=b):
                        break
                return b.data

            eng_cf = WorkflowEngine(root / "wf-s16-cf", enable_dbos=False)
            try:
                parked = eng_cf.run(wf_audit_confirm_reopen, run_id="r-s16-cf", raise_on_park=False)
                self.assertEqual("parked_action_required", parked.status)
                self.assertIn("senior_escalation_audit", parked.parked_report or {})
                confirm_mode[0] = False
                eng_cf.reopen_run("r-s16-cf", reason="operator updated dependencies", max_rounds_delta=3)
                res_cf = eng_cf.run(wf_audit_confirm_reopen, run_id="r-s16-cf", raise_on_park=False)
                self.assertEqual("succeeded", res_cf.status, res_cf.error)
            finally:
                eng_cf.close()

    def test_s17_squash_reintegration_lineage_parallel_multi_target_rework_and_periodic_wait_validation(self) -> None:
        from dispatcher_sdk.core.db import wf_converge_loops, wf_waits

        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()

            # Part A: Squash re-integration (development_integrate with base_commit=base)
            # preserves downstream code_cleanup edits across upstream coder rework.
            observed_cleanup_rev2: dict[str, str] = {}
            u2_bumped = {"v2": False}

            @step(name="prep_s17", reworkable=False, produces_git_commit=True)
            def prep_s17(ctx) -> dict:
                for rel, text in (
                    ("src/u1/A.java", "// base u1\n"),
                    ("src/u2/B.java", "// base u2\n"),
                    ("src/shared/Shared.java", "// base shared\n"),
                ):
                    p = ctx.workspace / rel
                    p.parent.mkdir(parents=True, exist_ok=True)
                    p.write_text(text, encoding="utf-8")
                return {"base": True}

            @step(name="coder_s17", reworkable=True, produces_git_commit=True)
            def coder_s17(ctx, *, base: dict, **_kw) -> dict:
                del base, _kw
                if ctx.instance_key == "u1":
                    p = ctx.workspace / "src/u1/A.java"
                    p.write_text("// coder u1 v1\n", encoding="utf-8")
                    return {"unit": "u1"}
                p = ctx.workspace / "src/u2/B.java"
                if ctx.rework_feedback:
                    u2_bumped["v2"] = True
                    p.write_text("// coder u2 v2\n", encoding="utf-8")
                else:
                    p.write_text("// coder u2 v1\n", encoding="utf-8")
                return {"unit": "u2"}

            @step(name="integrate_s17", reworkable=False, produces_git_commit=True)
            def integrate_s17(ctx, *, base: dict, coders: list, **_kw) -> dict:
                del base, _kw
                heads = [c.git_commit.head_sha for c in coders if c.git_commit is not None]
                res = ctx.git.merge_commits(None, heads, raise_on_conflict=True)
                assert res.merged_commit is not None
                # Overwrite workspace with merged content so harvest_and_commit creates a squash commit parented on base.
                for rel in ("src/u1/A.java", "src/u2/B.java", "src/shared/Shared.java"):
                    content = res.merged_commit.read_bytes(rel)
                    dest = ctx.workspace / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(content)
                return {"merged": res.merged_commit.head_sha}

            @step(name="cleanup_s17", reworkable=True, produces_git_commit=True)
            def cleanup_s17(ctx, *, integrated: dict, **_kw) -> dict:
                del integrated, _kw
                if ctx.rev == 1:
                    (ctx.workspace / "src/u1/A.java").write_text("// cleanup preserved u1\n", encoding="utf-8")
                    (ctx.workspace / "src/shared/Shared.java").write_text("// cleanup preserved shared\n", encoding="utf-8")
                else:
                    observed_cleanup_rev2["A"] = (ctx.workspace / "src/u1/A.java").read_text(encoding="utf-8")
                    observed_cleanup_rev2["B"] = (ctx.workspace / "src/u2/B.java").read_text(encoding="utf-8")
                    observed_cleanup_rev2["Shared"] = (ctx.workspace / "src/shared/Shared.java").read_text(encoding="utf-8")
                return {"cleaned_rev": ctx.rev}

            @step(name="build_s17", reworkable=False)
            def build_s17(ctx, *, cleaned: dict, **_kw) -> dict:
                del cleaned, _kw
                b_txt = (ctx.workspace / "src/u2/B.java").read_text(encoding="utf-8")
                if "u2 v2" not in b_txt:
                    raise RuntimeError("build failed: src/u2/B.java needs v2")
                a_txt = (ctx.workspace / "src/u1/A.java").read_text(encoding="utf-8")
                if "cleanup preserved u1" not in a_txt:
                    raise RuntimeError("build failed: cleanup edit to A.java was lost!")
                return {"passed": True}

            @step(name="rev_s17")
            def rev_s17(ctx, *, build: dict) -> Decision:
                del ctx, build
                return Decision.ok("verified")

            def sup_s17(inc: dict) -> Decision:
                u2_tid = next(t["ticket_id"] for t in inc["allowed_rework_targets"] if t.get("instance_key") == "u2")
                return Decision.rework(u2_tid, instructions="bump u2 to v2")

            @workflow(supervision=SupervisionPolicy(supervisor=sup_s17, max_retries=2))
            async def wf_squash_lineage(ctx: WorkflowContext) -> dict:
                base = await prep_s17()
                u1 = coder_s17["u1"](base=base, base_commit=base)
                u2 = coder_s17["u2"](base=base, base_commit=base)
                ordered = [u1, u2]
                for turn in ctx.converge("dev_s17", max_rounds=4):
                    await ctx.all(ordered)
                    integ = await integrate_s17(base=base, coders=ordered, base_commit=base)
                    cln = await cleanup_s17(integrated=integ, base_commit=integ)
                    bld = await build_s17(cleaned=cln, base_commit=cln)
                    if await turn.decide(rev_s17, build=bld):
                        return bld.data
                raise AssertionError("unreachable")

            eng_a = WorkflowEngine(root / "wf-s17-a", enable_dbos=False)
            try:
                res_a = eng_a.run(wf_squash_lineage, run_id="r-s17-a")
                self.assertEqual("succeeded", res_a.status, res_a.error)
                self.assertTrue(u2_bumped["v2"])
                self.assertEqual("// cleanup preserved u1\n", observed_cleanup_rev2.get("A"))
                self.assertEqual("// cleanup preserved shared\n", observed_cleanup_rev2.get("Shared"))
                self.assertEqual("// coder u2 v2\n", observed_cleanup_rev2.get("B"))
            finally:
                eng_a.close()

            # Part B: Parallel multi-target Decision.rework & periodic Decision.wait validation.
            p_feedback: dict[str, list] = {"u1": [], "u2": []}
            periodic_waits = [0]

            @step(name="coder_p17", reworkable=True)
            def coder_p17(ctx) -> dict:
                unit = str(ctx.instance_key)
                if ctx.rework_feedback:
                    p_feedback[unit].append(ctx.rework_feedback)
                    return {"fixed": True}
                return {"fixed": False}

            @step(name="gate_p17")
            def gate_p17(ctx, *, u1: dict, u2: dict) -> dict:
                del ctx
                if not u1.data.get("fixed") or not u2.data.get("fixed"):
                    raise RuntimeError("both u1 and u2 need rework")
                return {"passed": True}

            def sup_p17(inc: dict) -> Decision:
                if inc.get("kind") == "periodic":
                    periodic_waits[0] += 1
                    return Decision.wait("coder_p17[u1]", reason="let normal scheduling proceed")
                by_unit = {t.get("instance_key"): t["ticket_id"] for t in inc["allowed_rework_targets"]}
                return Decision.coerce({
                    "action": "rework",
                    "target": by_unit["u1"],
                    "targets": [by_unit["u1"], by_unit["u2"]],
                    "instructions": "fix both units in parallel",
                })

            @workflow(supervision=SupervisionPolicy(supervisor=sup_p17, every_assignments=1, max_retries=2))
            async def wf_parallel_rework(ctx: WorkflowContext) -> dict:
                u1 = coder_p17["u1"]()
                u2 = coder_p17["u2"]()
                for turn in ctx.converge("conv_p17", max_rounds=4):
                    await ctx.all([u1, u2])
                    g = await gate_p17(u1=u1, u2=u2)
                    if await turn.decide(rev_s17, build=g):
                        return g.data
                raise AssertionError("unreachable")

            eng_b = WorkflowEngine(root / "wf-s17-b", enable_dbos=False)
            try:
                res_b = eng_b.run(wf_parallel_rework, run_id="r-s17-b")
                self.assertEqual("succeeded", res_b.status, res_b.error)
                self.assertEqual(1, len(p_feedback["u1"]))
                self.assertEqual(1, len(p_feedback["u2"]))
                self.assertGreater(periodic_waits[0], 0)
                self.assertTrue(any(ev["event_type"] == "periodic_supervision_error" and
                                    "allowed_wait_keys" in ev["payload"]["error"]
                                    for ev in eng_b.store.trace_events("r-s17-b")))
                with eng_b.store.transaction(read_only=True) as conn:
                    loop_row = conn.execute(
                        sa.select(wf_converge_loops).where(
                            wf_converge_loops.c.run_id == "r-s17-b",
                            wf_converge_loops.c.loop_key == "root/converge:conv_p17",
                        )
                    ).mappings().one()
                    self.assertEqual(2, int(loop_row["current_round"]))
                    wait_rows = conn.execute(
                        sa.select(wf_waits).where(wf_waits.c.run_id == "r-s17-b")
                    ).mappings().all()
                    self.assertEqual([], wait_rows)
            finally:
                eng_b.close()


if __name__ == "__main__":
    unittest.main()

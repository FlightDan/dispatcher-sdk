"""Quickstart example demonstrating `open_agents`, `BashHarnessAdapter`, `CallableAgentAdapter`, and ACL governance."""

from __future__ import annotations

from pathlib import Path
import tempfile
from typing import Any

from dispatcher_sdk import (
    CallableAgentAdapter,
    ModelTurnResponse,
    ToolCallRequest,
    open_agents,
)


class _DemoModelClient:
    """Minimal ModelClient stub demonstrating single-turn tool use inside BashHarnessAdapter."""

    def complete_turn(self, messages: Any, tools: Any, *, model: str, reasoning: Any = None, timeout_seconds: Any = None) -> ModelTurnResponse:
        if any(m.get("role") == "tool" for m in messages):
            return ModelTurnResponse(text="demo-bash-done", input_tokens=50, output_tokens=10)
        return ModelTurnResponse(
            tool_calls=[ToolCallRequest(id="c1", name="bash", arguments={"command": "echo ok_from_bash"})],
            input_tokens=40,
            output_tokens=12,
        )


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        app = open_agents(
            state_dir=Path(tmp) / "state",
            model_client=_DemoModelClient(),
            adapters={"callable": CallableAgentAdapter(lambda req, port: {"echo": req.input, "agent": req.agent})},
            helper={"runtime": {"name": "callable"}},
            worker={
                "runtime": {"name": "bash", "model": "openai/gpt-5"},
                "tools": {"shell": True},
                "access": {"invoke": ["helper"]},
            },
        )
        try:
            print("worker ask:", app.ask("worker", "run quick command"))
            print("helper ask:", app.ask("helper", {"hello": "world"}))
        finally:
            app.close()


if __name__ == "__main__":
    main()

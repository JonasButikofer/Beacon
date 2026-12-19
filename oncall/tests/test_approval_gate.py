"""The approval gate in handoff.run: no network, no LLM, no warehouse.

Covers what went wrong on 2026-12-02 (a reject from a new shell still pushed, because the setting was
read from the environment at resume time): the requirement now travels with the incident.
"""
import pytest
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command

from beacon_oncall import config as C
from beacon_oncall.agentic import handoff


@pytest.fixture
def graph(monkeypatch, tmp_path):
    opened = []
    monkeypatch.setattr(C, "REPORTS_DIR", tmp_path)
    monkeypatch.setattr(handoff, "report", lambda *a, **k: "report")
    monkeypatch.setattr(handoff, "_commit", lambda *a, **k: "sha")
    monkeypatch.setattr(handoff, "_pr_base", lambda ref: "master")
    monkeypatch.setattr(handoff, "_open_pr", lambda branch, *a, **k: opened.append(branch) or f"https://pr/{branch}")
    monkeypatch.setattr(handoff, "_remember", lambda *a, **k: [])
    monkeypatch.setattr(handoff, "Sandbox", lambda *a, **k: None)
    monkeypatch.setattr(handoff.C, "PUSH_BRANCHES", True)
    monkeypatch.setattr(handoff.C, "WRITE_OPS_ROW", False)
    g = StateGraph(dict)
    g.add_node("handoff", handoff.run)
    g.add_edge(START, "handoff")
    g.add_edge("handoff", END)
    return g.compile(checkpointer=MemorySaver()), opened


def state(require_approval: bool) -> dict:
    return {"incident": {"incident_id": "t1", "base_ref": "origin/master", "require_approval": require_approval},
            "candidates": [{"n": 1, "status": "passed", "title": "fix", "branch": "oncall/t1/fix-1", "summary": "s"}],
            "usage": [], "diagnosis": {}, "sandbox": {"schema": "sbx_t1"}}


def cfg():
    return {"configurable": {"thread_id": "t1"}}


def test_approve_pushes(graph, monkeypatch):
    g, opened = graph
    monkeypatch.delenv("ONCALL_CONFIRM", raising=False)           # resume from a fresh shell
    g.invoke(state(True), cfg())
    assert g.get_state(cfg()).next == ("handoff",)                # paused at the gate
    assert opened == []
    g.invoke(Command(resume="approve"), cfg())
    assert opened == ["oncall/t1/fix-1"]


def test_reject_pushes_nothing_even_without_env(graph, monkeypatch):
    g, opened = graph
    monkeypatch.delenv("ONCALL_CONFIRM", raising=False)
    g.invoke(state(True), cfg())
    out = g.invoke(Command(resume="reject"), cfg())
    assert opened == []
    assert out["handoff"]["pr_urls"] == {}
    assert any("kept local" in n for n in out["handoff"]["notes"])


def test_no_approval_required_pushes_straight_away(graph, monkeypatch):
    g, opened = graph
    monkeypatch.delenv("ONCALL_CONFIRM", raising=False)
    g.invoke(state(False), cfg())
    assert opened == ["oncall/t1/fix-1"]


def test_env_can_add_approval_but_not_remove_it(graph, monkeypatch):
    g, opened = graph
    monkeypatch.setenv("ONCALL_CONFIRM", "1")
    g.invoke(state(False), cfg())
    assert opened == [] and g.get_state(cfg()).next == ("handoff",)


def test_unknown_model_has_no_price():
    from beacon_oncall import llm
    with pytest.raises(ValueError):
        llm.cost_usd("some-other-model", 10, 10)
    assert llm.cost_usd("claude-haiku-5-5", 1_000_000, 0) == pytest.approx(0.10)

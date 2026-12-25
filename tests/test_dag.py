"""Validate the Airflow DAG definition and task wiring without requiring Airflow installed."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
import types
from pathlib import Path

from claims_pipeline.generate import generate

DAG_PATH = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "claims_lakehouse_dag.py"


class _TaskNode:
    def __init__(self, name: str, fn, kwargs: dict, edges: list[tuple[str, str]]) -> None:
        self.name = name
        self.fn = fn
        self.kwargs = kwargs
        self._edges = edges

    def __rshift__(self, other: _TaskNode) -> _TaskNode:
        self._edges.append((self.name, other.name))
        return other


def _load_dag_with_stub(monkeypatch):
    captured: dict = {"dag_kwargs": {}, "tasks": {}, "edges": []}

    def dag_decorator(**dag_kwargs):
        captured["dag_kwargs"] = dag_kwargs

        def wrap(fn):
            return fn

        return wrap

    def task_decorator(_fn=None, **task_kwargs):
        def wrap(fn):
            captured["tasks"][fn.__name__] = {"fn": fn, "kwargs": task_kwargs}

            def invoke(*args):
                for arg in args:
                    if isinstance(arg, _TaskNode):
                        captured["edges"].append((arg.name, fn.__name__))
                return _TaskNode(fn.__name__, fn, task_kwargs, captured["edges"])

            return invoke

        return wrap(_fn) if _fn is not None else wrap

    airflow_mod = types.ModuleType("airflow")
    sdk_mod = types.ModuleType("airflow.sdk")
    sdk_mod.dag = dag_decorator
    sdk_mod.task = task_decorator
    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_mod)

    spec = importlib.util.spec_from_file_location("claims_lakehouse_dag_under_test", DAG_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module, captured


def test_dag_metadata_and_dependencies(monkeypatch):
    _, captured = _load_dag_with_stub(monkeypatch)
    assert captured["dag_kwargs"]["dag_id"] == "claims_lakehouse_daily"
    assert captured["dag_kwargs"]["schedule"] == "0 6 * * *"
    assert captured["dag_kwargs"]["catchup"] is False
    assert captured["dag_kwargs"]["max_active_runs"] == 1

    assert set(captured["tasks"]) == {
        "ingest_bronze",
        "build_silver",
        "quality_gate",
        "generate_dq_report",
        "dbt_build",
    }
    assert captured["tasks"]["generate_dq_report"]["kwargs"].get("trigger_rule") == "all_done"
    assert captured["edges"] == [
        ("ingest_bronze", "build_silver"),
        ("build_silver", "quality_gate"),
        ("quality_gate", "dbt_build"),
        ("quality_gate", "generate_dq_report"),
    ]


def test_dag_tasks_execute_and_propagate_warehouse_env_to_dbt(tmp_path, monkeypatch):
    _, captured = _load_dag_with_stub(monkeypatch)
    data_dir = tmp_path / "data"
    monkeypatch.setenv("CLAIMS_DATA_DIR", str(data_dir))
    monkeypatch.delenv("CLAIMS_WAREHOUSE", raising=False)
    monkeypatch.setenv("CLAIMS_PHI_SALT", "test-salt")

    generate(data_dir / "landing", batches=1, members=15, providers=3, claims=30, seed=11)

    rows = captured["tasks"]["ingest_bronze"]["fn"]()
    assert rows == 48
    changes = captured["tasks"]["build_silver"]["fn"](rows)
    assert changes == {"providers": 3, "members": 15, "claims": 30}
    captured["tasks"]["quality_gate"]["fn"](changes)

    report_path = Path(captured["tasks"]["generate_dq_report"]["fn"]())
    assert report_path == data_dir / "dq_report.html"
    assert report_path.exists()
    assert "PASS" in report_path.read_text(encoding="utf-8")

    seen: dict = {}

    def fake_run(cmd, *, check, env):
        seen["cmd"] = cmd
        seen["check"] = check
        seen["env"] = env

    monkeypatch.setattr(subprocess, "run", fake_run)
    captured["tasks"]["dbt_build"]["fn"]()
    assert seen["check"] is True
    assert seen["cmd"][:2] == ["dbt", "build"]
    assert Path(seen["env"]["CLAIMS_WAREHOUSE"]) == (data_dir / "warehouse.duckdb").resolve()

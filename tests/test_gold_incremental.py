"""Compare persisted incremental results with a full refresh after real CDC."""

from pathlib import Path

from dbt.cli.main import dbtRunner

from claims_pipeline.ingest import ingest_landing
from claims_pipeline.phi import tokenize
from claims_pipeline.quality import run_checks
from claims_pipeline.silver import build_silver
from claims_pipeline.warehouse import connect

from .conftest import SALT, land


def test_incremental_claims_matches_full_refresh(tmp_path, source, landing, monkeypatch):
    warehouse = tmp_path / "warehouse.duckdb"
    project = Path(__file__).resolve().parents[1] / "dbt"
    monkeypatch.setenv("CLAIMS_WAREHOUSE", str(warehouse))
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "logs"))

    # dbt must open its own connection, so close Python's connection before each run.
    def apply(batch_no, batch):
        land(landing, batch_no, batch)
        with connect(warehouse) as con:
            ingest_landing(con, landing)
            build_silver(con, SALT)
            assert all(r["passed"] for r in run_checks(con) if r["severity"] == "error")

    def build(*extra):
        result = dbtRunner().invoke([
            "build", "--project-dir", str(project), "--profiles-dir", str(project),
            *extra,
        ])
        assert result.success, result.exception or result.result

    def rows():
        with connect(warehouse) as con:
            return con.execute("SELECT * FROM gold.fct_claims ORDER BY claim_id").fetchall()

    apply(0, source.snapshot(40, 5, 200))
    build()
    for batch_no in range(1, 4):
        batch = source.incremental(20)
        assert any(c["_op"] == "U" for c in batch["claims"])
        assert any(c["_op"] == "D" for c in batch["claims"])
        assert any(m["_op"] == "U" for m in batch["members"])
        apply(batch_no, batch)
        build()
        incremental = rows()
        assert len(incremental) == len(source.claims)
        assert {r[0] for r in incremental} == set(source.claims)
        build()  # Reprocess the same watermark without any new source data.
        assert rows() == incremental
        build("--full-refresh")
        assert rows() == incremental

    # Provider attribute update (in_network flip) must propagate incrementally.
    provider = next(iter(source.providers.values()))
    provider["in_network"] = not provider["in_network"]
    apply(4, {"members": [], "providers": [source._cdc("U", dict(provider))], "claims": []})
    build()
    incremental_after_provider = rows()
    build("--full-refresh")
    assert rows() == incremental_after_provider


def test_gold_safe_harbor_90_plus_and_marts(tmp_path, source, landing, monkeypatch):
    warehouse = tmp_path / "warehouse.duckdb"
    project = Path(__file__).resolve().parents[1] / "dbt"
    monkeypatch.setenv("CLAIMS_WAREHOUSE", str(warehouse))
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "logs"))

    snap = source.snapshot(25, 4, 80)
    # Guarantee an over-89 member with a restricted ZIP prefix and a younger member.
    elder = snap["members"][0]
    elder["date_of_birth"] = "1930-05-15"
    elder["zip_code"] = "03601"
    younger = snap["members"][1]
    younger["date_of_birth"] = "1990-05-15"
    younger["zip_code"] = "10001"

    land(landing, 0, snap)
    with connect(warehouse) as con:
        ingest_landing(con, landing)
        build_silver(con, SALT)
        run_checks(con)

    result = dbtRunner().invoke([
        "build", "--project-dir", str(project), "--profiles-dir", str(project),
    ])
    assert result.success, result.exception or result.result

    with connect(warehouse) as con:
        elder_row = con.execute(
            "SELECT birth_year, age_band, zip3 FROM gold.dim_member WHERE member_token = ?",
            [tokenize(elder["member_id"], SALT)],
        ).fetchone()
        assert elder_row == (None, "65+", "000")

        younger_row = con.execute(
            "SELECT birth_year, zip3 FROM gold.dim_member WHERE member_token = ?",
            [tokenize(younger["member_id"], SALT)],
        ).fetchone()
        assert younger_row == (1990, "100")

        for mart in (
            "mart_monthly_paid_by_specialty",
            "mart_provider_denial_rates",
            "mart_plan_cost_summary",
            "mart_clinical_cost_drivers",
        ):
            assert con.execute(f"SELECT count(*) FROM gold.{mart}").fetchone()[0] > 0

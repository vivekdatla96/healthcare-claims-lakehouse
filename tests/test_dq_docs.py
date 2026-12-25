import pytest

from claims_pipeline.dq_docs import collect_report_data, generate_dq_report
from claims_pipeline.ingest import ingest_landing
from claims_pipeline.quality import DataQualityError, run_checks
from claims_pipeline.silver import build_silver

from .conftest import SALT, land


def test_dq_report_handles_empty_warehouse(con, tmp_path):
    out = generate_dq_report(con, tmp_path / "reports" / "dq.html")
    html_text = out.read_text(encoding="utf-8")
    assert out.exists()
    assert "NO RUNS" in html_text
    assert "No data quality runs recorded yet." in html_text


def test_dq_report_renders_passing_run_and_audit_sections(con, source, landing, tmp_path):
    land(landing, 0, source.snapshot(20, 4, 50))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    run_checks(con)

    data = collect_report_data(con)
    assert data["summary"]["gate_status"] == "PASS"
    assert data["summary"]["error_failures"] == 0
    assert data["summary"]["total_ingested_files"] == 3
    assert len(data["watermarks"]) == 3

    out = generate_dq_report(con, tmp_path / "dq_report.html")
    html_text = out.read_text(encoding="utf-8")
    assert "PASS" in html_text
    assert "claims_amounts_non_negative" in html_text
    assert "members_no_restricted_zip3" in html_text
    assert "batch_0000.jsonl" in html_text


def test_dq_report_shows_failure_and_tracks_run_history(con, source, landing, tmp_path):
    land(landing, 0, source.snapshot(10, 3, 30))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    run_checks(con)

    con.execute("UPDATE silver.claims SET claim_status = 'BOGUS' WHERE claim_id = 'C00000001'")
    with pytest.raises(DataQualityError):
        run_checks(con)

    data = collect_report_data(con)
    assert data["summary"]["gate_status"] == "FAIL"
    assert data["summary"]["error_failures"] == 1
    assert len(data["run_history"]) == 2

    out = generate_dq_report(con, tmp_path / "dq_report.html")
    html_text = out.read_text(encoding="utf-8")
    assert "FAIL" in html_text
    assert "claims_valid_status" in html_text

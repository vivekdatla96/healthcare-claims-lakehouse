import pytest

from claims_pipeline.ingest import ingest_landing
from claims_pipeline.quality import Check, DataQualityError, run_checks
from claims_pipeline.silver import build_silver

from .conftest import SALT, land


def test_quality_gate_blocks_bad_data(con, source, landing):
    land(landing, 0, source.snapshot(10, 3, 30))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    con.execute("UPDATE silver.claims SET paid_amount = billed_amount + 1, "
                "allowed_amount = billed_amount WHERE claim_id = 'C00000001'")
    with pytest.raises(DataQualityError, match="claims_paid_le_allowed_le_billed"):
        run_checks(con)
    logged = con.execute(
        "SELECT count(*) FROM audit.dq_results WHERE NOT passed").fetchall()[0][0]
    assert logged >= 1


def test_warn_checks_are_recorded_but_do_not_block(con, source, landing):
    land(landing, 0, source.snapshot(10, 3, 30))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    checks = [Check("always_warns", "SELECT 3", severity="warn"),
              Check("always_passes", "SELECT 0")]
    results = run_checks(con, checks)
    assert [(r["check"], r["passed"], r["failing_rows"]) for r in results] == [
        ("always_warns", False, 3), ("always_passes", True, 0)]
    stored = con.execute("SELECT check_name, severity, passed FROM audit.dq_results "
                         "ORDER BY check_name").fetchall()
    assert stored == [("always_passes", "error", True), ("always_warns", "warn", False)]


def test_each_run_gets_its_own_run_id(con, source, landing):
    land(landing, 0, source.snapshot(10, 3, 30))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    run_checks(con)
    run_checks(con)
    runs = con.execute("SELECT count(DISTINCT run_id) FROM audit.dq_results").fetchall()[0][0]
    assert runs == 2


@pytest.mark.parametrize(
    ("mutation_sql", "expected_check"),
    [
        (
            "UPDATE silver.claims SET billed_amount = -10, allowed_amount = -10, paid_amount = -10 "
            "WHERE claim_id = 'C00000001'",
            "claims_amounts_non_negative",
        ),
        (
            "UPDATE silver.claims SET claim_status = 'DENIED', allowed_amount = 50, paid_amount = 25 "
            "WHERE claim_id = 'C00000001'",
            "claims_denied_has_zero_paid",
        ),
        (
            "UPDATE silver.member_history SET zip3 = '036' WHERE is_current",
            "members_no_restricted_zip3",
        ),
    ],
)
def test_new_financial_adjudication_and_safe_harbor_checks(
    con, source, landing, mutation_sql, expected_check
):
    land(landing, 0, source.snapshot(10, 3, 30))
    ingest_landing(con, landing)
    build_silver(con, SALT)
    con.execute(mutation_sql)
    with pytest.raises(DataQualityError, match=expected_check):
        run_checks(con)

"""Generate standalone HTML data quality docs from warehouse audit tables.

Reads `audit.dq_results`, `audit.watermarks`, and `audit.ingest_log` and writes
a self-contained HTML report (no external assets or JS dependencies) showing
latest gate status, per-check results, historical run trends, and ingestion
observability.
"""

from __future__ import annotations

import html
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

log = logging.getLogger(__name__)


def _table_exists(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, table],
    ).fetchone()
    return row is not None


def _fmt_ts(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def collect_report_data(
    con: duckdb.DuckDBPyConnection,
    history_limit: int = 15,
    ingest_limit: int = 20,
) -> dict[str, Any]:
    """Collect data quality results, run history, watermarks, and ingest audit logs."""
    latest_run: str | None = None
    latest_checked_at: Any = None
    latest_checks: list[dict[str, Any]] = []
    run_history: list[dict[str, Any]] = []

    if _table_exists(con, "audit", "dq_results"):
        latest = con.execute("""
            SELECT run_id, max(checked_at) AS checked_at
            FROM audit.dq_results
            GROUP BY run_id
            ORDER BY checked_at DESC, run_id DESC
            LIMIT 1
        """).fetchone()
        if latest:
            latest_run, latest_checked_at = latest[0], latest[1]
            rows = con.execute("""
                SELECT check_name, severity, failing_rows, passed, checked_at
                FROM audit.dq_results
                WHERE run_id = ?
                ORDER BY passed ASC, severity ASC, check_name ASC
            """, [latest_run]).fetchall()
            latest_checks = [
                {
                    "check_name": r[0],
                    "severity": r[1],
                    "failing_rows": int(r[2]),
                    "passed": bool(r[3]),
                    "checked_at": r[4],
                }
                for r in rows
            ]

        hist_rows = con.execute("""
            SELECT
                run_id,
                max(checked_at) AS checked_at,
                count(*) AS total_checks,
                count(*) FILTER (WHERE passed) AS passed_checks,
                count(*) FILTER (WHERE NOT passed AND severity = 'error') AS error_failures,
                count(*) FILTER (WHERE NOT passed AND severity = 'warn') AS warn_failures,
                coalesce(sum(failing_rows), 0) AS failing_rows
            FROM audit.dq_results
            GROUP BY run_id
            ORDER BY checked_at DESC, run_id DESC
            LIMIT ?
        """, [history_limit]).fetchall()
        run_history = [
            {
                "run_id": r[0],
                "checked_at": r[1],
                "total_checks": int(r[2]),
                "passed_checks": int(r[3]),
                "error_failures": int(r[4]),
                "warn_failures": int(r[5]),
                "failing_rows": int(r[6]),
            }
            for r in hist_rows
        ]

    watermarks: list[dict[str, Any]] = []
    if _table_exists(con, "audit", "watermarks"):
        wm_rows = con.execute("""
            SELECT entity, last_seq, updated_at
            FROM audit.watermarks
            ORDER BY entity
        """).fetchall()
        watermarks = [
            {"entity": r[0], "last_seq": int(r[1]), "updated_at": r[2]}
            for r in wm_rows
        ]

    recent_ingests: list[dict[str, Any]] = []
    total_ingested_files = 0
    total_ingested_rows = 0
    if _table_exists(con, "audit", "ingest_log"):
        totals = con.execute(
            "SELECT count(*), coalesce(sum(row_count), 0) FROM audit.ingest_log"
        ).fetchone()
        if totals:
            total_ingested_files, total_ingested_rows = int(totals[0]), int(totals[1])
        ing_rows = con.execute("""
            SELECT entity, file_path, row_count, file_hash, loaded_at
            FROM audit.ingest_log
            ORDER BY loaded_at DESC, file_path DESC
            LIMIT ?
        """, [ingest_limit]).fetchall()
        recent_ingests = [
            {
                "entity": r[0],
                "file_name": Path(r[1]).name,
                "row_count": int(r[2]),
                "file_hash": r[3][:12],
                "loaded_at": r[4],
            }
            for r in ing_rows
        ]

    error_failures = sum(1 for c in latest_checks if not c["passed"] and c["severity"] == "error")
    warn_failures = sum(1 for c in latest_checks if not c["passed"] and c["severity"] == "warn")
    passed_checks = sum(1 for c in latest_checks if c["passed"])
    if not latest_checks:
        gate_status = "NO RUNS"
    elif error_failures > 0:
        gate_status = "FAIL"
    else:
        gate_status = "PASS"

    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "latest_run": latest_run,
        "latest_checked_at": latest_checked_at,
        "summary": {
            "gate_status": gate_status,
            "total_checks": len(latest_checks),
            "passed_checks": passed_checks,
            "error_failures": error_failures,
            "warn_failures": warn_failures,
            "total_failing_rows": sum(c["failing_rows"] for c in latest_checks),
            "total_ingested_files": total_ingested_files,
            "total_ingested_rows": total_ingested_rows,
        },
        "latest_checks": latest_checks,
        "run_history": run_history,
        "watermarks": watermarks,
        "recent_ingests": recent_ingests,
    }


def _badge(label: str, variant: str) -> str:
    return f'<span class="badge badge-{variant}">{html.escape(label)}</span>'


def render_html(data: dict[str, Any]) -> str:
    """Render collected audit data into a standalone HTML document."""
    s = data["summary"]
    gate = s["gate_status"]
    gate_variant = "pass" if gate == "PASS" else ("fail" if gate == "FAIL" else "muted")

    if data["latest_checks"]:
        check_rows = "\n".join(
            f"<tr>"
            f"<td><code>{html.escape(c['check_name'])}</code></td>"
            f"<td>{_badge(c['severity'].upper(), 'err' if c['severity'] == 'error' else 'warn')}</td>"
            f"<td>{_badge('PASS' if c['passed'] else 'FAIL', 'pass' if c['passed'] else 'fail')}</td>"
            f"<td class='num'>{c['failing_rows']:,}</td>"
            f"<td>{html.escape(_fmt_ts(c['checked_at']))}</td>"
            f"</tr>"
            for c in data["latest_checks"]
        )
    else:
        check_rows = "<tr><td colspan='5' class='empty'>No data quality runs recorded yet.</td></tr>"

    if data["run_history"]:
        history_parts = []
        for r in data["run_history"]:
            badge = _badge("PASS", "pass") if r["error_failures"] == 0 else _badge("FAIL", "fail")
            history_parts.append(
                f"<tr>"
                f"<td><code>{html.escape(r['run_id'])}</code></td>"
                f"<td>{html.escape(_fmt_ts(r['checked_at']))}</td>"
                f"<td>{badge}</td>"
                f"<td class='num'>{r['passed_checks']}/{r['total_checks']}</td>"
                f"<td class='num'>{r['error_failures']}</td>"
                f"<td class='num'>{r['warn_failures']}</td>"
                f"<td class='num'>{r['failing_rows']:,}</td>"
                f"</tr>"
            )
        history_rows = "\n".join(history_parts)
    else:
        history_rows = "<tr><td colspan='7' class='empty'>No historical runs recorded yet.</td></tr>"

    if data["watermarks"]:
        wm_rows = "\n".join(
            f"<tr>"
            f"<td><code>{html.escape(w['entity'])}</code></td>"
            f"<td class='num'>{w['last_seq']:,}</td>"
            f"<td>{html.escape(_fmt_ts(w['updated_at']))}</td>"
            f"</tr>"
            for w in data["watermarks"]
        )
    else:
        wm_rows = "<tr><td colspan='3' class='empty'>No silver watermarks recorded yet.</td></tr>"

    if data["recent_ingests"]:
        ingest_rows = "\n".join(
            f"<tr>"
            f"<td><code>{html.escape(i['entity'])}</code></td>"
            f"<td><code>{html.escape(i['file_name'])}</code></td>"
            f"<td class='num'>{i['row_count']:,}</td>"
            f"<td><code>{html.escape(i['file_hash'])}</code></td>"
            f"<td>{html.escape(_fmt_ts(i['loaded_at']))}</td>"
            f"</tr>"
            for i in data["recent_ingests"]
        )
    else:
        ingest_rows = "<tr><td colspan='5' class='empty'>No bronze files ingested yet.</td></tr>"

    run_meta = (
        f"Run <code>{html.escape(data['latest_run'])}</code> &middot; "
        f"{html.escape(_fmt_ts(data['latest_checked_at']))}"
        if data["latest_run"]
        else "No runs yet"
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Healthcare Claims Lakehouse &mdash; Data Quality Docs</title>
<style>
  :root {{
    --bg: #f8fafc; --card: #ffffff; --border: #e2e8f0; --text: #0f172a; --muted: #64748b;
    --pass-bg: #dcfce7; --pass-fg: #166534; --fail-bg: #fee2e2; --fail-fg: #991b1b;
    --warn-bg: #fef3c7; --warn-fg: #92400e; --err-bg: #fce7f3; --err-fg: #9d174d;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0; padding: 2rem; background: var(--bg); color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    line-height: 1.5;
  }}
  main {{ max-width: 1100px; margin: 0 auto; }}
  header {{
    display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap;
    gap: 1rem; margin-bottom: 1.5rem; border-bottom: 1px solid var(--border); padding-bottom: 1rem;
  }}
  h1 {{ margin: 0; font-size: 1.5rem; }}
  h2 {{ margin: 2rem 0 0.75rem; font-size: 1.1rem; }}
  .meta {{ color: var(--muted); font-size: 0.875rem; }}
  .kpis {{
    display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
    gap: 1rem; margin-bottom: 1.5rem;
  }}
  .kpi {{
    background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 1rem;
  }}
  .kpi-label {{ font-size: 0.75rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); }}
  .kpi-value {{ font-size: 1.5rem; font-weight: 600; margin-top: 0.25rem; }}
  .card {{
    background: var(--card); border: 1px solid var(--border); border-radius: 8px;
    overflow-x: auto;
  }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.875rem; }}
  th, td {{ padding: 0.65rem 0.9rem; border-bottom: 1px solid var(--border); text-align: left; }}
  th {{ background: #f1f5f9; font-weight: 600; color: #334155; }}
  tr:last-child td {{ border-bottom: none; }}
  td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  td.empty {{ text-align: center; color: var(--muted); padding: 1.5rem; }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.82rem; }}
  .badge {{
    display: inline-block; padding: 0.15rem 0.5rem; border-radius: 999px;
    font-size: 0.72rem; font-weight: 600; letter-spacing: 0.03em;
  }}
  .badge-pass {{ background: var(--pass-bg); color: var(--pass-fg); }}
  .badge-fail {{ background: var(--fail-bg); color: var(--fail-fg); }}
  .badge-warn {{ background: var(--warn-bg); color: var(--warn-fg); }}
  .badge-err  {{ background: var(--err-bg);  color: var(--err-fg); }}
  .badge-muted {{ background: #e2e8f0; color: #475569; }}
  .grid-2 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 1.5rem; }}
  footer {{ margin-top: 2rem; color: var(--muted); font-size: 0.8rem; text-align: right; }}
</style>
</head>
<body>
<main>
  <header>
    <div>
      <h1>Healthcare Claims Lakehouse &mdash; Data Quality Docs</h1>
      <div class="meta">{run_meta}</div>
    </div>
    <div>{_badge(gate, gate_variant)}</div>
  </header>

  <section class="kpis">
    <div class="kpi">
      <div class="kpi-label">Checks Passed</div>
      <div class="kpi-value">{s['passed_checks']} / {s['total_checks']}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Blocking Errors</div>
      <div class="kpi-value">{s['error_failures']}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Warnings</div>
      <div class="kpi-value">{s['warn_failures']}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Failing Rows</div>
      <div class="kpi-value">{s['total_failing_rows']:,}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Bronze Files / Rows</div>
      <div class="kpi-value">{s['total_ingested_files']:,} / {s['total_ingested_rows']:,}</div>
    </div>
  </section>

  <h2>Latest Quality Gate Checks</h2>
  <div class="card">
    <table>
      <thead>
        <tr>
          <th>Check</th><th>Severity</th><th>Status</th>
          <th class="num">Failing Rows</th><th>Checked At</th>
        </tr>
      </thead>
      <tbody>{check_rows}</tbody>
    </table>
  </div>

  <h2>Quality Run History</h2>
  <div class="card">
    <table>
      <thead>
        <tr>
          <th>Run ID</th><th>Checked At</th><th>Gate</th>
          <th class="num">Passed</th><th class="num">Errors</th>
          <th class="num">Warnings</th><th class="num">Failing Rows</th>
        </tr>
      </thead>
      <tbody>{history_rows}</tbody>
    </table>
  </div>

  <div class="grid-2">
    <div>
      <h2>Silver High-Water Marks</h2>
      <div class="card">
        <table>
          <thead><tr><th>Entity</th><th class="num">Last Seq</th><th>Updated At</th></tr></thead>
          <tbody>{wm_rows}</tbody>
        </table>
      </div>
    </div>
    <div>
      <h2>Recent Bronze Ingests</h2>
      <div class="card">
        <table>
          <thead>
            <tr><th>Entity</th><th>File</th><th class="num">Rows</th><th>SHA-256</th><th>Loaded At</th></tr>
          </thead>
          <tbody>{ingest_rows}</tbody>
        </table>
      </div>
    </div>
  </div>

  <footer>Generated {html.escape(data['generated_at'])}</footer>
</main>
</body>
</html>
"""


def generate_dq_report(con: duckdb.DuckDBPyConnection, output_path: Path) -> Path:
    """Query warehouse audit tables and write the standalone HTML data docs report."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    data = collect_report_data(con)
    output_path.write_text(render_html(data), encoding="utf-8")
    log.info("wrote data quality report to %s (gate=%s)", output_path, data["summary"]["gate_status"])
    return output_path

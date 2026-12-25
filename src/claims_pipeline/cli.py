"""Command line entry point.

    python -m claims_pipeline generate --batches 3
    python -m claims_pipeline ingest
    python -m claims_pipeline silver
    python -m claims_pipeline quality
    python -m claims_pipeline report [--output data/dq_report.html]
    python -m claims_pipeline status [--json]
    python -m claims_pipeline run          # ingest -> silver -> quality
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any

from . import generate as gen
from .config import Settings
from .dq_docs import collect_report_data, generate_dq_report
from .ingest import ingest_landing
from .quality import DataQualityError, run_checks
from .silver import build_silver
from .warehouse import connect


def _collect_status(con) -> dict[str, Any]:
    layers: dict[str, dict[str, int]] = {"bronze": {}, "silver": {}, "gold": {}}
    tables = con.execute("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('bronze', 'silver', 'gold')
          AND table_type = 'BASE TABLE'
        ORDER BY table_schema, table_name
    """).fetchall()
    for schema, table in tables:
        count = con.execute(f'SELECT count(*) FROM "{schema}"."{table}"').fetchone()[0]
        layers[schema][table] = int(count)

    audit = collect_report_data(con, history_limit=1, ingest_limit=5)
    return {
        "layers": layers,
        "watermarks": {w["entity"]: w["last_seq"] for w in audit["watermarks"]},
        "latest_dq_run": audit["latest_run"],
        "dq_summary": audit["summary"],
    }


def _print_status(status: dict[str, Any]) -> None:
    dq = status["dq_summary"]
    print(
        f"quality gate: {dq['gate_status']} "
        f"({dq['passed_checks']}/{dq['total_checks']} passed, "
        f"{dq['error_failures']} errors, {dq['warn_failures']} warnings)"
    )
    if status["watermarks"]:
        wm_str = ", ".join(f"{k}={v}" for k, v in status["watermarks"].items())
        print(f"watermarks: {wm_str}")
    for layer in ("bronze", "silver", "gold"):
        tables = status["layers"][layer]
        if tables:
            counts = ", ".join(f"{name}={cnt}" for name, cnt in tables.items())
            print(f"{layer}: {counts}")
        else:
            print(f"{layer}: (no tables)")


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="claims", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write synthetic CDC batches to the landing zone")
    g.add_argument("--batches", type=int, default=3)
    g.add_argument("--members", type=int, default=200)
    g.add_argument("--providers", type=int, default=25)
    g.add_argument("--claims", type=int, default=1000)
    g.add_argument("--seed", type=int, default=42)
    r = sub.add_parser("report", help="generate HTML data quality docs from audit tables")
    r.add_argument("--output", type=Path, default=None, help="output HTML file path")
    st = sub.add_parser("status", help="print warehouse row counts, watermarks, and DQ status")
    st.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")
    for name in ("ingest", "silver", "quality", "run"):
        sub.add_parser(name)
    return p


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = _parser().parse_args(argv)
    settings = Settings.from_env()

    if args.cmd == "generate":
        files = gen.generate(settings.landing_dir, args.batches, args.members, args.providers,
                             args.claims, args.seed)
        print(f"wrote {len(files)} files to {settings.landing_dir}")
        return 0

    con = connect(settings.warehouse_path)
    try:
        if args.cmd in ("ingest", "run"):
            loaded = [r for r in ingest_landing(con, settings.landing_dir) if not r.skipped]
            print(f"bronze: {len(loaded)} new files, {sum(r.rows for r in loaded)} rows")
        if args.cmd in ("silver", "run"):
            for r in build_silver(con, settings.phi_salt):
                print(f"silver.{r.entity}: {r.changes} changes applied")
        if args.cmd in ("quality", "run"):
            results = run_checks(con)
            print(f"quality: {sum(r['passed'] for r in results)}/{len(results)} checks passed")
        if args.cmd == "report":
            output = args.output or (settings.data_dir / "dq_report.html")
            out = generate_dq_report(con, output)
            print(f"report: wrote {out}")
        if args.cmd == "status":
            status = _collect_status(con)
            if args.as_json:
                print(json.dumps(status, indent=2))
            else:
                _print_status(status)
    except DataQualityError as exc:
        print(f"quality gate failed: {exc}", file=sys.stderr)
        return 2
    finally:
        con.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

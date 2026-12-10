"""Phase 7: data quality checks.

Each check returns a CheckResult. A failed check with severity "block" stops the
pipeline (raises QualityError); "warn" is logged and recorded but lets data through.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from pulselake import config

log = logging.getLogger(__name__)


class QualityError(Exception):
    """A blocking data quality check failed."""


@dataclass
class CheckResult:
    name: str
    passed: bool
    severity: str  # "block" or "warn"
    detail: str


def check_not_empty(stats: dict) -> CheckResult:
    ok = stats.get("rows_in", 0) > 0
    return CheckResult("input_not_empty", ok, "block", f"rows_in={stats.get('rows_in', 0)}")


def check_quarantine_rate(stats: dict) -> list[CheckResult]:
    rows_in = stats.get("rows_in", 0)
    rate = stats.get("rows_bad", 0) / rows_in if rows_in else 0.0
    detail = f"quarantine rate {rate:.2%}"
    return [
        CheckResult("quarantine_rate_block", rate <= config.QUARANTINE_BLOCK_RATE, "block", detail),
        CheckResult("quarantine_rate_warn", rate <= config.QUARANTINE_WARN_RATE, "warn", detail),
    ]


def check_row_accounting(stats: dict) -> CheckResult:
    """Every input row is either good, bad, or a dropped duplicate: nothing vanishes."""
    total = stats.get("rows_good", 0) + stats.get("rows_bad", 0) + stats.get("rows_duplicate", 0)
    ok = total == stats.get("rows_in", 0) and stats.get("rows_duplicate", 0) >= 0
    return CheckResult("row_accounting", ok, "block",
                       f"in={stats.get('rows_in')} good={stats.get('rows_good')} "
                       f"bad={stats.get('rows_bad')} dup={stats.get('rows_duplicate')}")


def check_reconciliation(stats: dict) -> CheckResult:
    """Facts in the warehouse for the hour must equal good silver rows."""
    ok = stats.get("facts_present") == stats.get("rows_good")
    return CheckResult("silver_vs_warehouse", ok, "block",
                       f"silver={stats.get('rows_good')} warehouse={stats.get('facts_present')}")


def evaluate(results: list[CheckResult]) -> str:
    """Log results; raise on a blocking failure. Returns 'success' or 'warning'."""
    status = "success"
    for r in results:
        if r.passed:
            log.info("PASS %s (%s)", r.name, r.detail)
            continue
        if r.severity == "block":
            log.error("FAIL %s (%s)", r.name, r.detail)
            raise QualityError(f"{r.name}: {r.detail}")
        log.warning("WARN %s (%s)", r.name, r.detail)
        status = "warning"
    return status


def run_silver_checks(stats: dict) -> str:
    return evaluate([check_not_empty(stats), check_row_accounting(stats),
                     *check_quarantine_rate(stats)])


def run_load_checks(stats: dict) -> str:
    return evaluate([check_reconciliation(stats)])

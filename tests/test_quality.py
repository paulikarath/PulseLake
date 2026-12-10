import pytest

from pulselake.quality.checks import QualityError, run_load_checks, run_silver_checks

GOOD = {"rows_in": 1000, "rows_good": 995, "rows_bad": 5, "rows_duplicate": 0}


def test_clean_hour_passes():
    assert run_silver_checks(GOOD) == "success"


def test_empty_input_blocks():
    with pytest.raises(QualityError, match="input_not_empty"):
        run_silver_checks({"rows_in": 0, "rows_good": 0, "rows_bad": 0, "rows_duplicate": 0})


def test_quarantine_rate_warns_between_1_and_5_percent():
    stats = {"rows_in": 1000, "rows_good": 970, "rows_bad": 30, "rows_duplicate": 0}
    assert run_silver_checks(stats) == "warning"


def test_quarantine_rate_blocks_above_5_percent():
    stats = {"rows_in": 1000, "rows_good": 900, "rows_bad": 100, "rows_duplicate": 0}
    with pytest.raises(QualityError, match="quarantine_rate_block"):
        run_silver_checks(stats)


def test_row_accounting_catches_vanished_rows():
    stats = {"rows_in": 1000, "rows_good": 900, "rows_bad": 5, "rows_duplicate": 0}
    with pytest.raises(QualityError, match="row_accounting"):
        run_silver_checks(stats)


def test_reconciliation():
    assert run_load_checks({"rows_good": 10, "facts_present": 10}) == "success"
    with pytest.raises(QualityError, match="silver_vs_warehouse"):
        run_load_checks({"rows_good": 10, "facts_present": 9})

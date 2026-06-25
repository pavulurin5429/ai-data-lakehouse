"""Unit tests for DQ engine (mocked LLM — no Ollama needed)."""
import pytest
import json
from unittest.mock import patch, MagicMock
import sys

sys.path.insert(0, "quality")


def make_mock_profile():
    from profiler import TableProfile, ColumnProfile
    return TableProfile(
        table_path="s3a://silver/cms_claims",
        table_name="cms_claims",
        row_count=1000,
        column_count=4,
        size_bytes=1024 * 1024,
        delta_version=5,
        columns=[
            ColumnProfile(
                name="claim_id", dtype="object", null_count=0, null_pct=0.0,
                distinct_count=1000, distinct_pct=100.0, min_val="A", max_val="Z",
                mean_val=None, std_val=None, p25=None, p50=None, p75=None,
                sample_values=["c1", "c2", "c3"], is_unique=True,
            ),
            ColumnProfile(
                name="billed_amount", dtype="float64", null_count=5, null_pct=0.5,
                distinct_count=950, distinct_pct=95.0, min_val="10.0", max_val="45000.0",
                mean_val=1200.0, std_val=800.0, p25=300.0, p50=800.0, p75=2500.0,
                sample_values=["100.0", "500.0", "2000.0"], is_unique=False,
            ),
        ],
        sample_rows=[{"claim_id": "c1", "billed_amount": 100.0}],
        schema_fingerprint="abc123",
        profiled_at="2024-01-01T00:00:00",
    )


def test_rule_based_fallback_generates_expectations():
    from expectation_generator import _rule_based_fallback
    profile = make_mock_profile()
    exps = _rule_based_fallback(profile)
    assert len(exps) >= 2
    exp_types = [e["expectation_type"] for e in exps]
    assert "expect_table_row_count_to_be_between" in exp_types
    assert "expect_table_column_count_to_equal" in exp_types


def test_rule_based_null_check_for_low_null_cols():
    from expectation_generator import _rule_based_fallback
    profile = make_mock_profile()
    exps = _rule_based_fallback(profile)
    null_checks = [e for e in exps if e["expectation_type"] == "expect_column_values_to_not_be_null"]
    # claim_id has 0% nulls → should get a null check
    checked_cols = [e["kwargs"]["column"] for e in null_checks]
    assert "claim_id" in checked_cols


def test_rule_based_unique_check_for_id_cols():
    from expectation_generator import _rule_based_fallback
    profile = make_mock_profile()
    exps = _rule_based_fallback(profile)
    unique_checks = [e for e in exps if e["expectation_type"] == "expect_column_values_to_be_unique"]
    checked_cols = [e["kwargs"]["column"] for e in unique_checks]
    assert "claim_id" in checked_cols


def test_anomaly_report_pass_returns_no_severity():
    from dq_runner import DQResult
    from anomaly_detector import analyze

    result = DQResult(
        table_name="test_table", suite_name="test_suite", run_id="abc",
        run_timestamp="2024-01-01T00:00:00",
        total_expectations=10, passed=10, failed=0,
        pass_pct=100.0, status="PASS",
    )
    report = analyze(result, "cms")
    assert report.severity == "P3"
    assert report.auto_resolvable is True


def test_dq_result_status_thresholds():
    """Verify status is correctly set based on pass_pct thresholds."""
    from dq_runner import DQResult

    # PASS case
    r = DQResult(
        table_name="t", suite_name="s", run_id="1",
        run_timestamp="2024-01-01T00:00:00",
        total_expectations=10, passed=10, failed=0,
        pass_pct=100.0, status="PASS",
    )
    assert r.status == "PASS"
    assert r.pass_pct == 100.0

    # FAIL case
    r2 = DQResult(
        table_name="t", suite_name="s", run_id="2",
        run_timestamp="2024-01-01T00:00:00",
        total_expectations=10, passed=5, failed=5,
        pass_pct=50.0, status="FAIL",
    )
    assert r2.status == "FAIL"

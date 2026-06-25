"""Unit tests for Kafka producers and Bronze writer."""
import pytest
import json
from datetime import datetime


def test_cms_claims_schema():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from cms_claims_producer import generate_claim

    claim = generate_claim()
    assert claim["claim_id"] is not None
    assert claim["member_id"] is not None
    assert isinstance(claim["billed_amount"], float)
    assert claim["billed_amount"] >= 0
    assert isinstance(claim["diagnosis_codes"], list)
    assert len(claim["diagnosis_codes"]) >= 1
    assert claim["claim_status"] in ["paid", "denied", "pending", "reversed"]
    datetime.fromisoformat(claim["event_timestamp"])


def test_financial_txn_schema():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from financial_txn_producer import generate_transaction

    txn = generate_transaction()
    assert txn["transaction_id"] is not None
    assert txn["account_id"] is not None
    assert txn["amount"] > 0
    assert txn["currency"] in ["USD", "EUR", "GBP", "CAD", "AUD", "JPY", "MXN"]
    assert isinstance(txn["is_fraud_flag"], bool)
    assert 0.0 <= txn["fraud_score"] <= 1.0


def test_supply_chain_schema():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from supply_chain_producer import generate_reading

    reading = generate_reading()
    assert reading["event_id"] is not None
    assert reading["device_id"] is not None
    assert isinstance(reading["reading"], float)
    assert isinstance(reading["is_anomaly"], bool)
    assert -90.0 <= reading["latitude"] <= 90.0
    assert -180.0 <= reading["longitude"] <= 180.0


def test_cms_claim_amounts_non_negative():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from cms_claims_producer import generate_claim

    for _ in range(100):
        c = generate_claim()
        assert c["billed_amount"] >= 0, "billed_amount must be >= 0"
        assert c["paid_amount"] >= 0, "paid_amount must be >= 0"
        assert c["allowed_amount"] >= 0, "allowed_amount must be >= 0"


def test_financial_txn_amounts_positive():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from financial_txn_producer import generate_transaction

    for _ in range(100):
        t = generate_transaction()
        assert t["amount"] > 0
        assert t["amount"] <= 50000


def test_supply_chain_anomaly_rate():
    import sys
    sys.path.insert(0, "ingestion/producers")
    from supply_chain_producer import generate_reading

    readings = [generate_reading() for _ in range(1000)]
    anomaly_rate = sum(1 for r in readings if r["is_anomaly"]) / len(readings)
    assert 0.0 <= anomaly_rate <= 0.15, f"Anomaly rate {anomaly_rate:.2%} outside expected range"

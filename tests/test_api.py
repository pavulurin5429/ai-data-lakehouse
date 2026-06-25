"""FastAPI endpoint tests."""
import pytest
import sys
sys.path.insert(0, "api")

from fastapi.testclient import TestClient
from main import app

client = TestClient(app)


def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_login_valid():
    r = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    assert r.status_code == 200
    data = r.json()
    assert "access_token" in data
    assert data["token_type"] == "bearer"


def test_login_invalid():
    r = client.post("/auth/token", data={"username": "admin", "password": "wrongpassword"})
    assert r.status_code == 401


def test_me_authenticated():
    login = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    token = login.json()["access_token"]
    r = client.get("/me", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    assert r.json()["username"] == "admin"
    assert "admin" in r.json()["roles"]


def test_me_unauthenticated():
    r = client.get("/me")
    assert r.status_code == 401


def test_datasets_list_admin():
    login = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    token = login.json()["access_token"]
    r = client.get("/datasets/", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    datasets = r.json()
    assert len(datasets) == 9
    names = [d["name"] for d in datasets]
    assert "cms_claims" in names
    assert "financial_mart" in names


def test_datasets_row_level_security():
    login = client.post("/auth/token", data={"username": "analyst_cms", "password": "analyst123"})
    token = login.json()["access_token"]
    r = client.get("/datasets/", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    datasets = r.json()
    domains = {d["domain"] for d in datasets}
    assert "cms" in domains
    assert "financial" not in domains


def test_lineage_graph():
    login = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    token = login.json()["access_token"]
    r = client.get("/lineage/", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    graph = r.json()
    assert "nodes" in graph
    assert "edges" in graph
    assert len(graph["nodes"]) > 0


def test_lineage_table_detail():
    login = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    token = login.json()["access_token"]
    r = client.get("/lineage/claims_cleaned", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    data = r.json()
    assert data["table"] == "claims_cleaned"
    assert data["layer"] == "silver"


def test_lineage_nonexistent_table():
    login = client.post("/auth/token", data={"username": "admin", "password": "admin123"})
    token = login.json()["access_token"]
    r = client.get("/lineage/nonexistent_table", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 404


def test_dq_manual_run_requires_admin():
    login = client.post("/auth/token", data={"username": "analyst_cms", "password": "analyst123"})
    token = login.json()["access_token"]
    r = client.post(
        "/quality/run",
        json={"table_name": "cms_claims"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert r.status_code == 403

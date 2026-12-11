"""Tests for the GraphQL API (src/api.py). They need the database, so they skip when it is not reachable."""
import os

import psycopg
import pytest
from fastapi.testclient import TestClient

import api


@pytest.fixture(scope="module")
def client():
    if not os.getenv("AI_READER_PASSWORD"):
        pytest.skip("AI_READER_PASSWORD not set")
    try:
        api.fetch("select 1")
    except psycopg.Error as err:
        pytest.skip(f"database not reachable: {err}")
    return TestClient(api.app)


def gql(client, query: str) -> dict:
    resp = client.post("/graphql", json={"query": query})
    assert resp.status_code == 200
    body = resp.json()
    assert "errors" not in body, body.get("errors")
    return body["data"]


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_kpis(client):
    k = gql(client, "{ kpis { totalSales totalBottles stores counties firstDate lastDate } }")["kpis"]
    assert k["totalSales"] > 0 and k["stores"] > 0
    assert k["firstDate"] <= k["lastDate"]


def test_monthly_sales_are_in_order(client):
    months = gql(client, "{ monthlySales { yearMonth salesDollars momChangePct } }")["monthlySales"]
    names = [m["yearMonth"] for m in months]
    assert names == sorted(names) and len(names) >= 2
    assert months[0]["momChangePct"] is None


def test_counties_ranked_and_nested_months(client):
    data = gql(client, "{ counties(limit: 3, perPerson: true) { countyName dollarsPerPerson monthly { yearMonth } } }")
    counties = data["counties"]
    assert len(counties) == 3
    values = [c["dollarsPerPerson"] for c in counties]
    assert values == sorted(values, reverse=True)
    assert counties[0]["monthly"]


def test_top_categories_shares_add_up(client):
    cats = gql(client, "{ topCategories(limit: 50) { categoryName sharePct } }")["topCategories"]
    assert 99 <= sum(c["sharePct"] for c in cats) <= 101


def test_inventory_risk_runs(client):
    rows = gql(client, "{ inventoryRisk(limit: 5) { storeName itemName timesUsualGap } }")["inventoryRisk"]
    assert all(r["timesUsualGap"] > 3 for r in rows)


def test_api_cannot_write(client):
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        api.fetch("delete from marts.dim_county")


def test_dashboard_page_is_served(client):
    resp = client.get("/")
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert "/graphql" in resp.text

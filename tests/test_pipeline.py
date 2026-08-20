"""Tests for marketing-data-pipeline — ETL, normalization, KPIs."""

import os

os.environ["DATABASE_URL"] = "sqlite:///./test_marketing.db"

from fastapi.testclient import TestClient

from app.main import CampaignDaily, RawEvent, app, engine

client = TestClient(app)


def _clean():
    CampaignDaily.__table__.drop(engine, checkfirst=True)
    RawEvent.__table__.drop(engine, checkfirst=True)
    RawEvent.__table__.create(engine)
    CampaignDaily.__table__.create(engine)


def _sample_events():
    return [
        {"channel": "google_ads", "event_date": "2026-08-01", "campaign": "summer", "metric": "impressions", "value": 1000},
        {"channel": "google_ads", "event_date": "2026-08-01", "campaign": "summer", "metric": "clicks", "value": 50},
        {"channel": "google_ads", "event_date": "2026-08-01", "campaign": "summer", "metric": "spend", "value": 25.0},
        {"channel": "google_ads", "event_date": "2026-08-01", "campaign": "summer", "metric": "conversions", "value": 5},
        {"channel": "meta_ads", "event_date": "2026-08-01", "campaign": "launch", "metric": "impressions", "value": 2000},
        {"channel": "meta_ads", "event_date": "2026-08-01", "campaign": "launch", "metric": "clicks", "value": 100},
        {"channel": "meta_ads", "event_date": "2026-08-01", "campaign": "launch", "metric": "spend", "value": 50.0},
        {"channel": "meta_ads", "event_date": "2026-08-01", "campaign": "launch", "metric": "conversions", "value": 10},
    ]


def test_health():
    assert client.get("/health").status_code == 200


def test_ingest_events():
    _clean()
    r = client.post("/ingest", json=_sample_events())
    assert r.status_code == 202
    assert r.json()["ingested"] == 8


def test_ingest_invalid_channel():
    _clean()
    r = client.post("/ingest", json=[{"channel": "unknown", "event_date": "2026-08-01", "campaign": "x", "metric": "clicks", "value": 1}])
    assert r.status_code == 422


def test_ingest_invalid_metric():
    _clean()
    r = client.post("/ingest", json=[{"channel": "google_ads", "event_date": "2026-08-01", "campaign": "x", "metric": "likes", "value": 1}])
    assert r.status_code == 422


def test_ingest_negative_value():
    _clean()
    r = client.post("/ingest", json=[{"channel": "google_ads", "event_date": "2026-08-01", "campaign": "x", "metric": "clicks", "value": -5}])
    assert r.status_code == 422


def test_pipeline_normalizes():
    _clean()
    client.post("/ingest", json=_sample_events())
    r = client.post("/run-pipeline")
    assert r.status_code == 200
    assert r.json()["processed"] == 2  # 2 campaigns

    # Check normalized rows
    campaigns = client.get("/campaigns").json()
    assert len(campaigns) == 2
    google = [c for c in campaigns if c["channel"] == "google_ads"][0]
    assert google["impressions"] == 1000
    assert google["clicks"] == 50
    assert google["spend"] == 25.0
    assert google["conversions"] == 5


def test_pipeline_idempotent():
    _clean()
    client.post("/ingest", json=_sample_events())
    client.post("/run-pipeline")
    # Re-ingest same data and run again — should update, not duplicate
    client.post("/ingest", json=_sample_events())
    r = client.post("/run-pipeline")
    assert r.json()["processed"] == 2
    campaigns = client.get("/campaigns").json()
    assert len(campaigns) == 2  # no duplicates


def test_kpis():
    _clean()
    client.post("/ingest", json=_sample_events())
    client.post("/run-pipeline")
    kpis = client.get("/kpis").json()
    assert len(kpis) == 2

    google = [k for k in kpis if k["channel"] == "google_ads"][0]
    assert google["impressions"] == 1000
    assert google["clicks"] == 50
    assert google["spend"] == 25.0
    assert google["conversions"] == 5
    assert google["ctr"] == 5.0  # 50/1000*100
    assert google["cpc"] == 0.5  # 25/50
    assert google["cpa"] == 5.0  # 25/5


def test_kpis_filter_by_channel():
    _clean()
    client.post("/ingest", json=_sample_events())
    client.post("/run-pipeline")
    kpis = client.get("/kpis", params={"channel": "meta_ads"}).json()
    assert len(kpis) == 1
    assert kpis[0]["channel"] == "meta_ads"


def test_ingest_csv():
    _clean()
    csv_data = "channel,event_date,campaign,metric,value\ngoogle_ads,2026-08-02,test,impressions,500\ngoogle_ads,2026-08-02,test,clicks,25\n"
    r = client.post("/ingest/csv", json={"file_content": csv_data})
    assert r.status_code == 202
    assert r.json()["ingested"] == 2


def test_ingest_csv_skips_malformed():
    _clean()
    csv_data = "channel,event_date,campaign,metric,value\ngoogle_ads,2026-08-02,test,impressions,500\nbadrow,notadate,test,clicks,25\n"
    r = client.post("/ingest/csv", json={"file_content": csv_data})
    assert r.json()["ingested"] == 1  # malformed row skipped


def test_empty_pipeline():
    _clean()
    r = client.post("/run-pipeline")
    assert r.json()["processed"] == 0
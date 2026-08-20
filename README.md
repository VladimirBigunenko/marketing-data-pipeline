# Marketing Data Pipeline

[![Python](https://img.shields.io/badge/Python-3.12-blue)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688)](https://fastapi.tiangolo.com/)
[![Tests](https://img.shields.io/badge/tests-12-brightgreen)](tests/)
[![License](https://img.shields.io/badge/License-MIT-yellow)](LICENSE)

An **ETL + analytics pipeline** for marketing data — the core of what
marketing analytics platforms (like Adverity) do. It ingests raw events
from multiple ad channels, normalizes them, and exposes marketing KPIs
via a clean REST API.

> **Why this project:** Adverity is a data-driven marketing platform. This
> demo shows I understand the *data engineering* side of their product:
> collecting data from many channels, cleaning/normalizing it, and turning
> it into actionable metrics.

---

## The pipeline

```text
┌──────────┐   ┌──────────────┐   ┌──────────────┐   ┌──────────┐
│ EXTRACT  │ → │  TRANSFORM   │ → │    LOAD      │ → │ ANALYZE  │
│ raw      │   │ normalize,   │   │ per-campaign │   │ KPIs,    │
│ events   │   │ pivot, dedupe│   │ daily rows   │   │ CTR/CPC  │
│ (API/CSV)│   │ validate     │   │ (idempotent) │   │ /CPA     │
└──────────┘   └──────────────┘   └──────────────┘   └──────────┘
     │
     └── channels: google_ads, meta_ads, tiktok_ads, email
```

## Features

- **EXTRACT** — ingest raw marketing events via JSON API or CSV upload
  - Multi-channel: Google Ads, Meta Ads, TikTok Ads, Email
  - Metrics: impressions, clicks, spend, conversions
  - Validation (unknown channel/metric, negative values rejected)
- **TRANSFORM + LOAD** — normalize raw events into per-campaign daily
  aggregates (pivot from one-row-per-metric to one-row-per-campaign)
  - **Idempotent**: re-running the pipeline updates, never duplicates
- **ANALYZE** — compute marketing KPIs per channel:
  - **CTR** (click-through rate), **CPC** (cost per click),
    **CPA** (cost per acquisition), **ROAS** (return on ad spend)
  - Filter by channel and date range

## Quickstart

```bash
uvicorn app.main:app --reload
# or
docker build -t marketing-pipeline .
docker run -p 8000:8000 marketing-pipeline
```

```bash
# 1. Ingest raw events (EXTRACT)
curl -X POST http://localhost:8000/ingest \
  -H "Content-Type: application/json" \
  -d '[{"channel":"google_ads","event_date":"2026-08-01","campaign":"summer","metric":"impressions","value":1000},
       {"channel":"google_ads","event_date":"2026-08-01","campaign":"summer","metric":"clicks","value":50},
       {"channel":"google_ads","event_date":"2026-08-01","campaign":"summer","metric":"spend","value":25.0},
       {"channel":"google_ads","event_date":"2026-08-01","campaign":"summer","metric":"conversions","value":5}]'

# 2. Run the pipeline (TRANSFORM + LOAD)
curl -X POST http://localhost:8000/run-pipeline

# 3. Get KPIs (ANALYZE)
curl http://localhost:8000/kpis
# → [{"channel":"google_ads","impressions":1000,"clicks":50,"spend":25.0,
#     "conversions":5,"ctr":5.0,"cpc":0.5,"cpa":5.0,"roas":2.0}]

# 4. Ingest via CSV
curl -X POST http://localhost:8000/ingest/csv \
  -H "Content-Type: application/json" \
  -d '{"file_content":"channel,event_date,campaign,metric,value\ngoogle_ads,2026-08-02,test,impressions,500"}'
```

## API

| Method | Path | Description |
|--------|------|-------------|
| POST | `/ingest` | Ingest raw events (JSON array) |
| POST | `/ingest/csv` | Ingest raw events (CSV text) |
| POST | `/run-pipeline` | Transform + load into normalized rows |
| GET | `/kpis` | Marketing KPIs per channel (filter by channel/date) |
| GET | `/campaigns` | Normalized per-campaign daily rows |
| GET | `/health` | Liveness |

## Skills demonstrated

| Skill | Where |
|-------|-------|
| **ETL / data pipelines** | Extract → Transform → Load, idempotent |
| **Data normalization** | Pivot raw events into aggregates |
| **FastAPI** | Async, Pydantic schemas, auto OpenAPI |
| **SQLAlchemy** | ORM, aggregation queries |
| **Marketing analytics** | CTR, CPC, CPA, ROAS computation |
| **TDD** | 12 tests: ingestion, validation, normalization, KPIs |

## License

MIT
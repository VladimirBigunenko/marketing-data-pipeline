"""Marketing Data Pipeline — ETL + analytics for marketing channels.

A FastAPI app that demonstrates the core of what marketing analytics
platforms (like Adverity) do: ingest raw marketing data from multiple
channels, transform/normalize it, and expose analytics via a clean API.

Pipeline: EXTRACT (raw channel data) → TRANSFORM (normalize, dedupe,
validate) → LOAD (into DB) → ANALYZE (aggregations, KPIs).

Channels supported: google_ads, meta_ads, tiktok_ads, email.
"""

import csv
import io
import os
from datetime import date, datetime, timedelta, timezone
from typing import List, Optional

from fastapi import Body, Depends, FastAPI, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import create_engine, func
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./marketing.db")

engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False} if "sqlite" in DATABASE_URL else {})
SessionLocal = sessionmaker(bind=engine, autoflush=False)


class Base(DeclarativeBase):
    pass


class RawEvent(Base):
    """A single raw marketing event from any channel (before normalization)."""
    __tablename__ = "raw_events"

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str]
    event_date: Mapped[date]
    campaign: Mapped[str]
    metric: Mapped[str]  # impressions | clicks | spend | conversions
    value: Mapped[float]
    source: Mapped[str] = mapped_column(default="api")


class CampaignDaily(Base):
    """Normalized per-campaign daily aggregates (after transform/load)."""
    __tablename__ = "campaign_daily"

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str]
    campaign: Mapped[str]
    event_date: Mapped[date]
    impressions: Mapped[int] = mapped_column(default=0)
    clicks: Mapped[int] = mapped_column(default=0)
    spend: Mapped[float] = mapped_column(default=0.0)
    conversions: Mapped[int] = mapped_column(default=0)


Base.metadata.create_all(engine)

app = FastAPI(title="Marketing Data Pipeline", version="1.0.0")

VALID_CHANNELS = {"google_ads", "meta_ads", "tiktok_ads", "email"}
VALID_METRICS = {"impressions", "clicks", "spend", "conversions"}


class RawEventIn(BaseModel):
    channel: str
    event_date: date
    campaign: str
    metric: str
    value: float


class CampaignDailyOut(BaseModel):
    channel: str
    campaign: str
    event_date: date
    impressions: int
    clicks: int
    spend: float
    conversions: int

    model_config = {"from_attributes": True}


class KpiOut(BaseModel):
    channel: str
    impressions: int
    clicks: int
    spend: float
    conversions: int
    ctr: float          # click-through rate %
    cpc: float          # cost per click
    cpa: float          # cost per acquisition
    roas: float         # return on ad spend (conversions assumed as value)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _validate_event(req: RawEventIn):
    if req.channel not in VALID_CHANNELS:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=f"Unknown channel: {req.channel}")
    if req.metric not in VALID_METRICS:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=f"Unknown metric: {req.metric}")
    if req.value < 0:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Value cannot be negative")


# --- EXTRACT: ingest raw events ---
@app.post("/ingest", status_code=status.HTTP_202_ACCEPTED)
def ingest(events: List[RawEventIn], db: Session = Depends(get_db)):
    """EXTRACT step: accept raw events from any channel."""
    for e in events:
        _validate_event(e)
        db.add(RawEvent(channel=e.channel, event_date=e.event_date, campaign=e.campaign, metric=e.metric, value=e.value, source="api"))
    db.commit()
    return {"ingested": len(events)}


@app.post("/ingest/csv", status_code=status.HTTP_202_ACCEPTED)
def ingest_csv(file_content: str = Body(..., embed=True), db: Session = Depends(get_db)):
    """EXTRACT step: accept raw events as CSV text.

    Expected columns: channel,event_date,campaign,metric,value
    """
    reader = csv.DictReader(io.StringIO(file_content))
    count = 0
    for row in reader:
        try:
            ev = RawEventIn(
                channel=row["channel"].strip(),
                event_date=date.fromisoformat(row["event_date"].strip()),
                campaign=row["campaign"].strip(),
                metric=row["metric"].strip(),
                value=float(row["value"]),
            )
        except (KeyError, ValueError):
            continue  # skip malformed rows
        _validate_event(ev)
        db.add(RawEvent(channel=ev.channel, event_date=ev.event_date, campaign=ev.campaign, metric=ev.metric, value=ev.value, source="csv"))
        count += 1
    db.commit()
    return {"ingested": count}


# --- TRANSFORM + LOAD: normalize raw events into daily aggregates ---
@app.post("/run-pipeline", status_code=status.HTTP_200_OK)
def run_pipeline(db: Session = Depends(get_db)):
    """TRANSFORM + LOAD: normalize raw events into per-campaign daily rows.

    This is the heart of the ETL: raw events (one row per metric) are
    pivoted into a single normalized row per (channel, campaign, date).
    """
    raw = db.query(RawEvent).all()
    if not raw:
        return {"processed": 0, "message": "No raw events to process"}

    # Pivot: group by (channel, campaign, date) and sum each metric
    agg = {}
    for ev in raw:
        key = (ev.channel, ev.campaign, ev.event_date)
        agg.setdefault(key, {"impressions": 0, "clicks": 0, "spend": 0.0, "conversions": 0})
        agg[key][ev.metric] += ev.value

    for (channel, campaign, d), metrics in agg.items():
        existing = (
            db.query(CampaignDaily)
            .filter(
                CampaignDaily.channel == channel,
                CampaignDaily.campaign == campaign,
                CampaignDaily.event_date == d,
            )
            .first()
        )
        if existing:
            # idempotent: update in place
            existing.impressions = int(metrics["impressions"])
            existing.clicks = int(metrics["clicks"])
            existing.spend = metrics["spend"]
            existing.conversions = int(metrics["conversions"])
        else:
            db.add(CampaignDaily(
                channel=channel, campaign=campaign, event_date=d,
                impressions=int(metrics["impressions"]),
                clicks=int(metrics["clicks"]),
                spend=metrics["spend"],
                conversions=int(metrics["conversions"]),
            ))

    # Clear processed raw events (already loaded)
    db.query(RawEvent).delete()
    db.commit()
    return {"processed": len(agg), "message": "Pipeline complete"}


# --- ANALYZE: KPIs ---
@app.get("/kpis", response_model=List[KpiOut])
def kpis(
    channel: Optional[str] = None,
    start: Optional[date] = None,
    end: Optional[date] = None,
    db: Session = Depends(get_db),
):
    """ANALYZE step: compute marketing KPIs per channel."""
    q = db.query(CampaignDaily)
    if channel:
        q = q.filter(CampaignDaily.channel == channel)
    if start:
        q = q.filter(CampaignDaily.event_date >= start)
    if end:
        q = q.filter(CampaignDaily.event_date <= end)

    rows = q.all()
    by_channel = {}
    for r in rows:
        c = by_channel.setdefault(r.channel, {"impressions": 0, "clicks": 0, "spend": 0.0, "conversions": 0})
        c["impressions"] += r.impressions
        c["clicks"] += r.clicks
        c["spend"] += r.spend
        c["conversions"] += r.conversions

    result = []
    for ch, m in by_channel.items():
        ctr = (m["clicks"] / m["impressions"] * 100) if m["impressions"] else 0.0
        cpc = (m["spend"] / m["clicks"]) if m["clicks"] else 0.0
        cpa = (m["spend"] / m["conversions"]) if m["conversions"] else 0.0
        roas = (m["conversions"] * 10 / m["spend"]) if m["spend"] else 0.0  # assume €10 value per conversion
        result.append(KpiOut(
            channel=ch, impressions=m["impressions"], clicks=m["clicks"],
            spend=round(m["spend"], 2), conversions=m["conversions"],
            ctr=round(ctr, 2), cpc=round(cpc, 2), cpa=round(cpa, 2), roas=round(roas, 2),
        ))
    return result


@app.get("/campaigns", response_model=List[CampaignDailyOut])
def campaigns(channel: Optional[str] = None, db: Session = Depends(get_db)):
    q = db.query(CampaignDaily)
    if channel:
        q = q.filter(CampaignDaily.channel == channel)
    return q.order_by(CampaignDaily.event_date).all()


@app.get("/health")
def health():
    return {"status": "ok", "service": "marketing-data-pipeline"}
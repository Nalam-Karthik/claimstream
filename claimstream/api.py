"""HTTP edge: accepts claims onto Kafka and serves decisions and the DLQ from Postgres."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from confluent_kafka import KafkaException
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import make_asgi_app
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from claimstream import metrics
from claimstream.events import ClaimIn, ClaimSubmitted
from claimstream.kafka import AsyncProducer, ensure_topics, producer_config
from claimstream.models import AccumulatorRow, ClaimRow, DeadLetterRow
from claimstream.processor import to_event
from claimstream.settings import get_settings

ACK_TIMEOUT_S = 10


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    await asyncio.to_thread(ensure_topics, settings)
    engine = create_async_engine(settings.async_database_url, pool_size=20, max_overflow=10)
    app.state.settings = settings
    app.state.sessions = async_sessionmaker(engine, expire_on_commit=False)
    app.state.producer = AsyncProducer(producer_config(settings))
    yield
    app.state.producer.close()
    await engine.dispose()


app = FastAPI(title="claimstream", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


async def db(request: Request) -> AsyncIterator[AsyncSession]:
    async with request.app.state.sessions() as session:
        yield session


DB = Annotated[AsyncSession, Depends(db)]


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/claims", status_code=202)
async def submit_claim(body: ClaimIn, request: Request, response: Response) -> dict[str, str]:
    event = ClaimSubmitted.from_request(body)
    settings = request.app.state.settings
    started = time.perf_counter()
    try:
        # Key = member_id: all of a member's claims land on one partition, in order.
        await asyncio.wait_for(
            request.app.state.producer.send(
                settings.submitted_topic, event.model_dump_json().encode(), body.member_id.encode()
            ),
            ACK_TIMEOUT_S,
        )
    except (KafkaException, TimeoutError) as exc:
        metrics.claims_ingested.labels("unavailable").inc()
        # Nothing was acknowledged, so the client must retry; the deterministic claim_id makes
        # that retry safe even if the first write did land.
        raise HTTPException(503, "claim intake temporarily unavailable, retry") from exc
    metrics.ingest_ack_seconds.observe(time.perf_counter() - started)
    metrics.claims_ingested.labels("accepted").inc()
    response.headers["Location"] = f"/v1/claims/{event.claim_id}"
    return {"claim_id": str(event.claim_id), "status": "submitted"}


@app.get("/v1/claims/{claim_id}")
async def get_claim(claim_id: UUID, session: DB) -> dict:
    row = await session.get(ClaimRow, claim_id)
    if row is None:
        raise HTTPException(404, "unknown claim, or not adjudicated yet")
    return to_event(row).model_dump(mode="json")


@app.get("/v1/members/{member_id}/accumulators/{year}")
async def get_accumulator(member_id: str, year: int, session: DB) -> dict:
    row = await session.get(AccumulatorRow, (member_id, year))
    if row is None:
        return {"member_id": member_id, "plan_year": year, "deductible_met_cents": 0, "oop_met_cents": 0}
    return {
        "member_id": member_id,
        "plan_year": year,
        "deductible_met_cents": row.deductible_met_cents,
        "oop_met_cents": row.oop_met_cents,
    }


@app.get("/v1/dlq")
async def list_dead_letters(session: DB, limit: int = 50) -> list[dict]:
    stmt = (
        select(DeadLetterRow)
        .where(DeadLetterRow.replayed_at.is_(None))
        .order_by(DeadLetterRow.id)
        .limit(min(limit, 500))
    )
    rows = (await session.execute(stmt)).scalars()
    return [
        {
            "id": r.id,
            "origin": f"{r.source_topic}/{r.source_partition}/{r.source_offset}",
            "error": r.error,
            "attempts": r.attempts,
            "created_at": r.created_at.isoformat(),
        }
        for r in rows
    ]


@app.post("/v1/dlq/{dead_letter_id}/replay", status_code=202)
async def replay_dead_letter(dead_letter_id: int, request: Request, session: DB) -> dict[str, str]:
    """Send a dead letter back through the main topic, e.g. after fixing the bug that failed it.
    Safe to repeat: the consumer recognises a claim it already decided."""
    async with session.begin():
        stmt = select(DeadLetterRow).where(DeadLetterRow.id == dead_letter_id).with_for_update()
        row = (await session.execute(stmt)).scalar_one_or_none()
        if row is None:
            raise HTTPException(404, "unknown dead letter")
        if row.replayed_at is not None:
            return {"status": "already replayed"}
        settings = request.app.state.settings
        await request.app.state.producer.send(settings.submitted_topic, row.payload, row.key)
        row.replayed_at = datetime.now(UTC)
    return {"status": "replayed"}

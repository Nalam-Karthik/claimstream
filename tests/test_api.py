import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from claimstream import api
from claimstream.models import DeadLetterRow
from tests.helpers import Running, make_event, scalar, wait_for
from tests.test_worker import adjudicator

CLAIM = {
    "member_id": "M000010",
    "provider_id": "P9",
    "external_claim_id": "API-1",
    "procedure_code": "99214",
    "billed_cents": 25_000,
    "service_date": "2026-04-01",
}


@pytest.fixture
def client(topics, clean_db, monkeypatch):
    monkeypatch.setattr(api, "get_settings", lambda: topics)
    with TestClient(api.app) as c:
        yield c


def test_submit_is_acked_then_adjudicated(client, topics, clean_db):
    r = client.post("/v1/claims", json=CLAIM)
    assert r.status_code == 202
    claim_id = r.json()["claim_id"]
    assert r.headers["location"] == f"/v1/claims/{claim_id}"
    assert client.get(f"/v1/claims/{claim_id}").status_code == 404  # not adjudicated yet

    with Running(adjudicator(topics, clean_db)):
        wait_for(lambda: client.get(f"/v1/claims/{claim_id}").status_code == 200)
    body = client.get(f"/v1/claims/{claim_id}").json()
    assert body["status"] == "approved"
    acc = client.get("/v1/members/M000010/accumulators/2026").json()
    assert acc["oop_met_cents"] == body["member_owes_cents"]


def test_resubmitting_the_same_claim_gets_the_same_id(client):
    first = client.post("/v1/claims", json=CLAIM).json()["claim_id"]
    second = client.post("/v1/claims", json=CLAIM).json()["claim_id"]
    assert first == second


@pytest.mark.parametrize(
    "patch", [{"procedure_code": "bad"}, {"billed_cents": 0}, {"member_id": ""}, {"service_date": "nope"}]
)
def test_invalid_claims_are_rejected_at_the_edge(client, patch):
    assert client.post("/v1/claims", json={**CLAIM, **patch}).status_code == 422


def test_accumulator_defaults_to_zero(client):
    assert client.get("/v1/members/M000011/accumulators/2026").json()["oop_met_cents"] == 0


def test_dead_letter_can_be_listed_and_replayed_once(client, topics, clean_db):
    event = make_event(77, member="M000012")
    with Session(clean_db) as s, s.begin():
        s.add(
            DeadLetterRow(
                source_topic=topics.submitted_topic,
                source_partition=0,
                source_offset=5,
                key=b"M000012",
                payload=event.model_dump_json().encode(),
                error="eligibility timeout",
                attempts=3,
            )
        )
    [letter] = client.get("/v1/dlq").json()
    assert letter["attempts"] == 3

    assert client.post(f"/v1/dlq/{letter['id']}/replay").json() == {"status": "replayed"}
    assert client.post(f"/v1/dlq/{letter['id']}/replay").json() == {"status": "already replayed"}
    assert client.get("/v1/dlq").json() == []
    assert client.post("/v1/dlq/999999/replay").status_code == 404

    with Running(adjudicator(topics, clean_db)):
        wait_for(lambda: scalar(clean_db, "select count(*) from claims where id = :i", i=event.claim_id) == 1)


def test_healthz_and_metrics(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    client.post("/v1/claims", json=CLAIM)
    assert "claimstream_claims_ingested_total" in client.get("/metrics/").text

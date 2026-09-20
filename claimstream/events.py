"""Wire format of the events on Kafka (JSON, validated with pydantic on both ends)."""

from datetime import UTC, date, datetime
from uuid import UUID, uuid5

from pydantic import BaseModel, Field

# Fixed namespace: the same (provider, external claim id) always maps to the same claim_id, so a
# provider that resubmits after a timeout produces a duplicate event the consumer can recognise.
CLAIM_NAMESPACE = UUID("6f1c2a4e-8d0b-4c7e-9a51-3b2f6d8e1c90")


def claim_id_for(provider_id: str, external_claim_id: str) -> UUID:
    return uuid5(CLAIM_NAMESPACE, f"{provider_id}:{external_claim_id}")


class ClaimIn(BaseModel):
    """Body of POST /v1/claims."""

    member_id: str = Field(min_length=1, max_length=64)
    provider_id: str = Field(min_length=1, max_length=64)
    external_claim_id: str = Field(min_length=1, max_length=128)
    procedure_code: str = Field(pattern=r"^[A-Z0-9]{5}$")
    billed_cents: int = Field(gt=0, le=100_000_000)
    service_date: date
    prior_auth_id: str | None = Field(default=None, max_length=64)


class ClaimSubmitted(ClaimIn):
    claim_id: UUID
    submitted_at: datetime

    @classmethod
    def from_request(cls, body: ClaimIn) -> "ClaimSubmitted":
        return cls(
            **body.model_dump(),
            claim_id=claim_id_for(body.provider_id, body.external_claim_id),
            submitted_at=datetime.now(UTC),
        )


class ClaimAdjudicated(BaseModel):
    claim_id: UUID
    member_id: str
    status: str
    reason: str | None
    allowed_cents: int
    member_owes_cents: int
    plan_pays_cents: int
    submitted_at: datetime
    adjudicated_at: datetime

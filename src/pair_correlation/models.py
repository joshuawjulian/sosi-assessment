from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, AwareDatetime, BaseModel, StringConstraints

type TrimmedStr = Annotated[str, StringConstraints(strip_whitespace=True)]
type TrimmedUpperStr = Annotated[str, StringConstraints(strip_whitespace=True, to_upper=True)]


def to_utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


type UtcDatetime = Annotated[AwareDatetime, AfterValidator(to_utc)]


class Entity(BaseModel):
    """Required fields entity_id, display_name, entity_type, active"""

    entity_id: TrimmedUpperStr
    display_name: TrimmedStr
    entity_type: Literal["OBJECT", "SENSOR"]
    active: bool


class Observation(BaseModel):
    """
    Required fields: observation_id, batch_id, entity_id, event_time, site,
    signal_type, source_system, confidence.
    """

    observation_id: TrimmedUpperStr
    batch_id: TrimmedUpperStr
    entity_id: TrimmedUpperStr
    event_time: UtcDatetime
    site: TrimmedStr
    signal_type: TrimmedStr
    source_system: TrimmedStr
    confidence: float


class Pair(BaseModel):
    """
    Required fields: pair_id, entity identifiers/names, evidence_count, first_seen, last_seen,
    correlation_score, strength
    """

    pair_id: TrimmedUpperStr
    entity_1_id: TrimmedUpperStr
    entity_1_name: TrimmedStr
    entity_2_id: TrimmedUpperStr
    entity_2_name: TrimmedStr
    evidence_count: int
    first_seen: UtcDatetime
    last_seen: UtcDatetime
    correlation_score: float
    strength: str


class Evidence(BaseModel):
    """
    Required fields: batch_id, observation IDs, timestamps, site, time difference, scoring
    reasons, evidence_score
    """

    batch_id: TrimmedUpperStr
    observation_ids: list[str]
    timestamps: list[UtcDatetime]
    site: TrimmedStr
    time_difference: float
    scoring_reasons: list[TrimmedStr]
    evidence_score: float


class Review(BaseModel):
    """Required fields: review_status, review_note, updated_at"""

    review_status: Literal["approved", "rejected", "pending"]
    review_note: TrimmedStr
    updated_at: UtcDatetime

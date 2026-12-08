from dataclasses import dataclass
from datetime import datetime
from typing import Literal


@dataclass(frozen=True, slots=True, kw_only=True)
class Entity:
    """Required fields entity_id, display_name, entity_type, active"""

    entity_id: int
    display_name: str
    entity_type: Literal["user", "group", "device"] | None
    active: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class Observation:
    """
    Required fields: observation_id, batch_id, entity_id, event_time, site,
    signal_type, source_system, confidence.
    """

    observation_id: int
    batch_id: int
    entity_id: int
    event_time: datetime
    site: str
    signal_type: str
    source_system: str
    confidence: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Pair:
    """
    Required fields: pair_id, entity identifiers/names, evidence_count, first_seen, last_seen,
    correlation_score, strength
    """

    pair_id: int
    entity_1_id: int
    entity_1_name: str
    entity_2_id: int
    entity_2_name: str
    evidence_count: int
    first_seen: datetime
    last_seen: datetime
    correlation_score: float
    strength: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Evidence:
    """
    Required fields: batch_id, observation IDs, timestamps, site, time difference, scoring
    reasons, evidence_score
    """

    batch_id: int
    observation_ids: list[int]
    timestamps: list[datetime]
    site: str
    time_difference: float
    scoring_reasons: list[str]
    evidence_score: float


@dataclass(frozen=True, slots=True, kw_only=True)
class Review:
    """Required fields: review_status, review_note, updated_at"""

    review_status: Literal["approved", "rejected", "pending"]
    review_note: str
    updated_at: datetime


-- Entity
CREATE TABLE IF NOT EXISTS entity (
    entity_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    active BOOLEAN NOT NULL
);

-- Pair
CREATE TABLE IF NOT EXISTS pair (
    pair_id TEXT PRIMARY KEY,
    entity_1_id TEXT NOT NULL references entity(entity_id),
    entity_2_id TEXT NOT NULL references entity(entity_id),
    evidence_count INT NOT NULL,
    first_seen TIMESTAMP WITH TIME ZONE NOT NULL,
    last_seen TIMESTAMP WITH TIME ZONE NOT NULL,
    correlation_score FLOAT NOT NULL,
    strength TEXT NOT NULL
);

-- Observation
CREATE TABLE IF NOT EXISTS observation (
    observation_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL,
    entity_id TEXT NOT NULL references entity(entity_id),
    event_time TIMESTAMP WITH TIME ZONE NOT NULL,
    site TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    source_system TEXT NOT NULL,
    confidence FLOAT NOT NULL
);

-- Observation Evidence Link
CREATE TABLE IF NOT EXISTS observation_evidence_link (
    observation_id TEXT NOT NULL references observation(observation_id),
    evidence_batch_id TEXT NOT NULL references evidence(batch_id),
    observation_time TIMESTAMP WITH TIME ZONE NOT NULL,
    PRIMARY KEY (observation_id, evidence_batch_id, observation_time)
);

-- Evidence
CREATE TABLE IF NOT EXISTS evidence (
    batch_id TEXT NOT NULL,
    site TEXT NOT NULL,
    time_difference FLOAT NOT NULL,
    scoring_reasons TEXT[] NOT NULL,
    evidence_score FLOAT NOT NULL
);

-- Review
CREATE TABLE IF NOT EXISTS review (
    review_status TEXT NOT NULL,
    review_note TEXT NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE
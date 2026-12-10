import json
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent

import polars as pl
import pytest

from pair_correlation.aggregation import evidence_count, evidence_time, first_last_evidence_time
from pair_correlation.correlation import make_pairs
from pair_correlation.loaders import load_entity_file, load_observation_file
from pair_correlation.pipeline import run_pipeline
from pair_correlation.scoring import remove_lower_scores, score_pairs
from pair_correlation.validation import (
    deduplicate_observations,
    remove_inactive_entities,
    remove_unknown_entities,
    remove_unknown_inactive_entities,
)

ENTITY_HEADER = "entity_id,display_name,entity_type,active"
OBSERVATION_HEADER = (
    "observation_id,batch_id,entity_id,event_time,site,signal_type,source_system,confidence"
)


def test_remove_unknown_entities(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,False
    E005,Entity 5,type_5,False
    """
    )
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O002,B002,E003,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    """
    )
    processed_entity_file = tmp_path / "entities.csv"
    processed_entity_file.write_text(entity_csv)
    entity_df, _ = load_entity_file(processed_entity_file)

    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    filtered_obs_df, removed_obs_df = remove_unknown_entities(entity_df, obs_df)

    filtered_obs = filtered_obs_df.collect()
    removed_obs = removed_obs_df.collect()

    assert filtered_obs.shape[0] == 3
    assert filtered_obs["entity_id"].to_list() == ["E001", "E002", "E005"]
    assert removed_obs.shape[0] == 2
    assert removed_obs["entity_id"].to_list() == ["E003", "E006"]


def test_remove_inactive_entities(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,False
    E005,Entity 5,type_5,False
    """
    )
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O002,B002,E003,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    """
    )
    processed_entity_file = tmp_path / "entities.csv"
    processed_entity_file.write_text(entity_csv)
    entity_df, _ = load_entity_file(processed_entity_file)

    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    filtered_obs_df, removed_obs_df = remove_inactive_entities(entity_df, obs_df)

    filtered_obs = filtered_obs_df.collect()
    removed_obs = removed_obs_df.collect()

    assert filtered_obs.shape[0] == 1
    assert filtered_obs["entity_id"].to_list() == ["E001"]
    assert removed_obs.shape[0] == 4
    assert removed_obs["entity_id"].to_list() == ["E002", "E003", "E005", "E006"]


def test_remove_unknown_inactive_entities(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,False
    E005,Entity 5,type_5,False
    """
    )
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O002,B002,E003,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    """
    )
    processed_entity_file = tmp_path / "entities.csv"
    processed_entity_file.write_text(entity_csv)
    entity_df, _ = load_entity_file(processed_entity_file)

    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    filtered_obs_df, unknown_df, removed_df = remove_unknown_inactive_entities(entity_df, obs_df)

    filtered_obs = filtered_obs_df.collect()
    unknown_obs = unknown_df.collect()
    removed_obs = removed_df.collect()

    assert filtered_obs.shape[0] == 1
    assert filtered_obs["entity_id"].to_list() == ["E001"]
    assert unknown_obs.shape[0] == 2
    assert unknown_obs["entity_id"].to_list() == ["E003", "E006"]
    assert removed_obs.shape[0] == 2
    assert removed_obs["entity_id"].to_list() == ["E002", "E005"]

    filtered_obs = filtered_obs_df.collect()

    assert filtered_obs.shape[0] == 1
    assert filtered_obs["entity_id"].to_list() == ["E001"]
    unknown = unknown_df.collect()
    removed = removed_df.collect()

    assert unknown.shape[0] == 2
    assert unknown["entity_id"].to_list() == ["E003", "E006"]
    assert removed.shape[0] == 2
    assert removed["entity_id"].to_list() == ["E002", "E005"]


def test_deduplicate_observations(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O002,B002,E003,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O002,B002,E003,2024-01-01T00:00:00Z,site_2,signal_2,system_2,0.8
    O003,B003,E005,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    O003,B003,E006,2024-01-01T00:00:00Z,site_3,signal_3,system_3,0.7
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    deduped_obs_df, removed_count = deduplicate_observations(obs_df)
    deduped_obs = deduped_obs_df.collect()

    assert deduped_obs.shape[0] == 3
    assert removed_count == 7
    assert deduped_obs["observation_id"].to_list() == ["O001", "O002", "O003"]


def test_make_pairs(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:00:00Z,site_1,signal_2,system_2,0.8
    O003,B002,E003,2024-01-01T00:00:00Z,site_2,signal_3,system_3,0.7
    O004,B002,E004,2024-01-01T00:00:00Z,site_2,signal_4,system_4,0.6
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    pairs = pairs_df.collect()

    assert pairs.shape[0] == 2
    assert pairs["pair_id"].to_list() == ["E001__E002", "E003__E004"]


def test_make_pairs_time(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E003,2024-01-01T00:30:01Z,site_1,signal_3,system_3,0.7
    O004,B001,E004,2024-01-01T00:29:59Z,site_1,signal_4,system_4,0.6
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    pairs = pairs_df.collect()

    assert pairs.shape[0] == 5
    assert set(pairs["pair_id"].to_list()) == {
        "E001__E002",
        "E002__E003",
        "E003__E004",
        "E001__E004",
        "E002__E004",
    }


SCORE_COLS = [
    "base_correlation",
    "same_signal_type",
    "different_source_system",
    "time_within_10_minutes",
    "time_within_30_minutes",
    "both_confidence_at_least_0_80",
    "evidence_score",
]


def test_pair_scores(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E003,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    print(scored_pairs_df.collect())
    scored_pairs = scored_pairs_df.collect()

    assert "evidence_score" in scored_pairs.columns
    assert scored_pairs["evidence_score"].to_list() == [70, 90, 60]


def test_pair_scores_time_boundary_10_minutes(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.8
    O002,B001,E002,2024-01-01T00:10:01Z,site_1,signal_1,system_2,0.8
    O003,B001,E003,2024-01-01T00:10:00Z,site_1,signal_1,system_3,0.8
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    scored_pairs = scored_pairs_df.collect()

    scored_pairs = scored_pairs.select("pair_id", *SCORE_COLS)
    print(scored_pairs)

    assert scored_pairs["time_within_10_minutes"].to_list() == [0, 15, 15]


def test_pair_scores_time_boundary_30_minutes(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.8
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_1,system_2,0.8
    O003,B001,E003,2024-01-01T00:30:01Z,site_1,signal_1,system_3,0.8
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    scored_pairs = scored_pairs_df.collect()

    scored_pairs = scored_pairs.select("pair_id", *SCORE_COLS)
    print(scored_pairs)

    assert scored_pairs.shape[0] == 2
    assert scored_pairs["time_within_30_minutes"].to_list() == [5, 0]


def test_remove_lower_scores(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    O001,B002,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B002,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B002,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    print(scored_pairs_df.collect())
    filtered_pairs_df = remove_lower_scores(scored_pairs_df)
    print(filtered_pairs_df.collect())
    filtered_pairs = filtered_pairs_df.collect()

    assert filtered_pairs.shape[0] == 2
    assert set(filtered_pairs["pair_id"].to_list()) == {"E001__E002"}


SMALLEST_TIME_DIFF = [
    "O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9",
    "O002,B001,E002,2024-01-01T00:28:00Z,site_1,signal_2,system_2,0.8",
    "O003,B001,E002,2024-01-01T00:29:00Z,site_1,signal_2,system_2,0.8",
]

LATEST_EVIDENCE_TIME = [
    "O001,B001,E001,2024-01-01T00:10:00Z,site_1,signal_1,system_1,0.9",
    "O002,B001,E002,2024-01-01T00:00:00Z,site_1,signal_2,system_2,0.8",
    "O003,B001,E002,2024-01-01T00:20:00Z,site_1,signal_2,system_2,0.8",
]

SMALLEST_ID = [
    "O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9",
    "O002,B001,E002,2024-01-01T00:10:00Z,site_1,signal_2,system_2,0.8",
    "O003,B001,E002,2024-01-01T00:10:00Z,site_1,signal_2,system_2,0.8",
]


@pytest.mark.parametrize(
    ("csv_body", ("expected")),
    [
        (SMALLEST_TIME_DIFF, ("O001", "O002")),
        (LATEST_EVIDENCE_TIME, ("O001", "O003")),
        (SMALLEST_ID, ("O001", "O002")),
    ],
)
def test_tie_breaking(tmp_path: Path, csv_body: list[str], expected: tuple[str, str]) -> None:
    observation_csv = "\n".join([OBSERVATION_HEADER, *csv_body]) + "\n"
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    filtered_pairs_df = remove_lower_scores(scored_pairs_df)
    filtered_pairs = filtered_pairs_df.collect()

    print(filtered_pairs)

    assert filtered_pairs.shape[0] == 1
    assert filtered_pairs[0]["observation_id_a"].item() == expected[0]
    assert filtered_pairs[0]["observation_id_b"].item() == expected[1]


def test_evidence_count(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O002,B001,E003,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    O001,B002,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B002,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B002,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)
    pairs_df = make_pairs(obs_df)
    print(pairs_df.collect())
    scored_pairs_df = score_pairs(pairs_df)
    print(scored_pairs_df.collect())
    counted_pairs_df = evidence_count(remove_lower_scores(scored_pairs_df))
    print(counted_pairs_df.collect())
    counted_pairs = counted_pairs_df.collect()
    assert "evidence_count" in counted_pairs.columns
    row = counted_pairs.filter(pl.col("pair_id") == "E001__E002")
    assert row["evidence_count"].item() == 2
    row = counted_pairs.filter(pl.col("pair_id") == "E002__E003")
    assert row["evidence_count"].item() == 1


def test_evidence_time(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    O001,B002,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B002,E002,2024-01-01T00:25:00Z,site_1,signal_2,system_2,0.8
    O003,B002,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)
    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    timed_pairs_df = evidence_time(remove_lower_scores(scored_pairs_df))
    print(timed_pairs_df.collect())
    timed_pairs = timed_pairs_df.collect()
    assert "evidence_time" in timed_pairs.columns


def test_first_last_evidence_time(tmp_path: Path) -> None:
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:30:00Z,site_1,signal_2,system_2,0.8
    O003,B001,E004,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    O004,B002,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O005,B002,E002,2024-01-01T00:25:00Z,site_1,signal_2,system_2,0.8
    O006,B002,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    O007,B003,E004,2024-01-01T00:12:00Z,site_1,signal_1,system_1,0.9
    O008,B003,E002,2024-01-01T00:25:00Z,site_1,signal_2,system_2,0.8
    O009,B003,E001,2024-01-01T00:07:00Z,site_1,signal_1,system_3,0.79
    """
    )
    processed_observation_file = tmp_path / "observations.csv"
    processed_observation_file.write_text(observation_csv)
    obs_df, _, _ = load_observation_file(processed_observation_file)
    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    timed_pairs_df = evidence_time(remove_lower_scores(scored_pairs_df))
    first_last_df = first_last_evidence_time(timed_pairs_df)
    print(first_last_df.collect())
    first_last = first_last_df.collect()
    assert "first_seen" in first_last.columns
    assert "last_seen" in first_last.columns
    row = first_last.filter(pl.col("pair_id") == "E001__E004")
    assert row.select("first_seen").item() == datetime(2024, 1, 1, 0, 7, tzinfo=UTC)
    assert row.select("last_seen").item() == datetime(2024, 1, 1, 0, 12, tzinfo=UTC)


def test_pair_evidence_json(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,True
    E003,Entity 3,type_3,True
    """
    )
    entity_file = tmp_path / "entities.csv"
    entity_file.write_text(entity_csv)
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:25:00Z,site_1,signal_1,system_2,0.8
    O003,B001,E003,2024-01-01T00:22:00Z,site_1,signal_1,system_3,0.8
    """
    )
    observation_file = tmp_path / "observations.csv"
    observation_file.write_text(observation_csv)
    run_pipeline(entity_file, observation_file, tmp_path)

    pair_evidence_file = tmp_path / "pair_evidence.json"
    with open(pair_evidence_file) as f:
        pair_evidence = json.load(f)
    # print(json.dumps(pair_evidence, indent=2))
    assert isinstance(pair_evidence, list)
    assert pair_evidence[0]["pair_id"] == "E001__E002"
    assert len(pair_evidence[0]["evidence"]) == 1
    assert len(pair_evidence) == 3


def test_pair_evidence_json_out_of_order(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,True
    E003,Entity 3,type_3,True
    """
    )
    entity_file = tmp_path / "entities.csv"
    entity_file.write_text(entity_csv)
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E003,2024-01-01T00:22:00Z,site_1,signal_1,system_3,0.8
    O002,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O003,B001,E002,2024-01-01T00:25:00Z,site_1,signal_1,system_2,0.8
    """
    )
    observation_file = tmp_path / "observations.csv"
    observation_file.write_text(observation_csv)
    run_pipeline(entity_file, observation_file, tmp_path)

    pair_evidence_file = tmp_path / "pair_evidence.json"
    with open(pair_evidence_file) as f:
        pair_evidence = json.load(f)
    # print(json.dumps(pair_evidence, indent=2))
    assert isinstance(pair_evidence, list)
    assert pair_evidence[0]["pair_id"] == "E001__E002"


def test_pair_10_min_boundary(tmp_path: Path) -> None:
    entity_csv = dedent(
        f"""\
    {ENTITY_HEADER}
    E001,Entity 1,type_1,True
    E002,Entity 2,type_2,True
    E003,Entity 3,type_3,True
    """
    )
    entity_file = tmp_path / "entities.csv"
    entity_file.write_text(entity_csv)
    observation_csv = dedent(
        f"""\
    {OBSERVATION_HEADER}
    O001,B001,E001,2024-01-01T00:00:00Z,site_1,signal_1,system_1,0.9
    O002,B001,E002,2024-01-01T00:10:00Z,site_1,signal_1,system_2,0.8
    O002,B001,E003,2024-01-01T00:10:01Z,site_1,signal_1,system_3,0.8
    """
    )
    observation_file = tmp_path / "observations.csv"
    observation_file.write_text(observation_csv)
    run_pipeline(entity_file, observation_file, tmp_path)

    pair_evidence_file = tmp_path / "pair_evidence.json"
    with open(pair_evidence_file) as f:
        pair_evidence = json.load(f)
    assert isinstance(pair_evidence, list)
    assert pair_evidence[0]["pair_id"] == "E001__E002"
    assert len(pair_evidence[0]["evidence"]) == 1
    assert len(pair_evidence) == 1

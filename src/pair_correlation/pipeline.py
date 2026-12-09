import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

import polars as pl

from pair_correlation.loaders import load_entity_file, load_observation_file
from pair_correlation.outputs import pair_evidence_table, rejected_records


def remove_unknown_entities(
    entities_df: pl.LazyFrame, observations_df: pl.LazyFrame
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    known_entities_df = entities_df.select("entity_id")
    unknown_df = observations_df.join(known_entities_df, on="entity_id", how="anti").with_columns(
        category=pl.lit("unknown_entity"),
        reason=pl.format("Entity ID {} is unknown", pl.col("entity_id")),
    )
    filtered_observations_df = observations_df.join(known_entities_df, on="entity_id", how="semi")
    return filtered_observations_df.sort("index"), unknown_df.sort("index")


def remove_inactive_entities(
    entities_df: pl.LazyFrame, observations_df: pl.LazyFrame
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    active_entities_df = entities_df.filter(pl.col("active"))
    inactive_df = observations_df.join(active_entities_df, on="entity_id", how="anti").with_columns(
        category=pl.lit("inactive_entity"),
        reason=pl.format("Entity ID {} is inactive", pl.col("entity_id")),
    )
    filtered_observations_df = observations_df.join(active_entities_df, on="entity_id", how="semi")
    return filtered_observations_df.sort("index"), inactive_df.sort("index")


def remove_unknown_inactive_entities(
    entities_df: pl.LazyFrame, observations_df: pl.LazyFrame
) -> tuple[pl.LazyFrame, pl.LazyFrame, pl.LazyFrame]:
    obs_df, unknown_df = remove_unknown_entities(entities_df, observations_df)
    obs_df, inactive_df = remove_inactive_entities(entities_df, obs_df)
    return obs_df.sort("index"), unknown_df.sort("index"), inactive_df.sort("index")


def deduplicate_observations(observations_df: pl.LazyFrame) -> tuple[pl.LazyFrame, int]:
    """Returns dedup'd frame with count of removed duplicates."""
    df = observations_df.sort("index").with_columns(
        pl.col("observation_id").is_first_distinct().alias("is_first")
    )

    kept_df = df.filter(pl.col("is_first"))
    return kept_df.drop("is_first"), df.select((~pl.col("is_first")).sum()).collect().item()


def make_pairs(obs_df: pl.LazyFrame) -> pl.LazyFrame:
    a = obs_df.select(pl.all().name.suffix("_a"))
    b = obs_df.select(pl.all().name.suffix("_b"))
    pairs = (
        a.join(b, left_on=["batch_id_a", "site_a"], right_on=["batch_id_b", "site_b"], how="inner")
        .with_columns(time_diff=(pl.col("event_time_a") - pl.col("event_time_b")).abs())
        .filter(pl.col("entity_id_a") < pl.col("entity_id_b"))
        .filter(pl.col("time_diff") <= pl.duration(minutes=30))
        .with_columns(pair_id=pl.format("{}__{}", pl.col("entity_id_a"), pl.col("entity_id_b")))
    )
    return pairs.rename({"batch_id_a": "batch_id", "site_a": "site"})


def score_pairs(pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    pairs_scored = pairs_df.with_columns(
        base_correlation=pl.lit(40),
        same_signal_type=pl.when(pl.col("signal_type_a") == pl.col("signal_type_b"))
        .then(pl.lit(20))
        .otherwise(0),
        different_source_system=pl.when(pl.col("source_system_a") != pl.col("source_system_b"))
        .then(pl.lit(15))
        .otherwise(0),
        time_within_10_minutes=pl.when(pl.col("time_diff") <= pl.duration(minutes=10))
        .then(pl.lit(15))
        .otherwise(0),
        time_within_30_minutes=pl.when(
            (pl.col("time_diff") <= pl.duration(minutes=30))
            & (pl.col("time_diff") > pl.duration(minutes=10))
        )
        .then(pl.lit(5))
        .otherwise(0),
        both_confidence_at_least_0_80=pl.when(
            (pl.col("confidence_a") >= 0.8) & (pl.col("confidence_b") >= 0.8)
        )
        .then(pl.lit(10))
        .otherwise(0),
    )
    pairs_scored = pairs_scored.with_columns(
        evidence_score=(
            pl.col("base_correlation")
            + pl.col("same_signal_type")
            + pl.col("different_source_system")
            + pl.col("time_within_10_minutes")
            + pl.col("time_within_30_minutes")
            + pl.col("both_confidence_at_least_0_80")
        )
    )
    return pairs_scored


def remove_lower_scores(scored_pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    scored_pairs_df = scored_pairs_df.with_columns(
        time_diff=(pl.col("event_time_a") - pl.col("event_time_b")).abs(),
        evidence_time=pl.max_horizontal("event_time_a", "event_time_b").alias("evidence_time"),
    )
    return scored_pairs_df.group_by("batch_id", "pair_id").agg(
        pl.all()
        .sort_by(
            [
                "evidence_score",
                "time_diff",
                "evidence_time",
                "observation_id_a",
                "observation_id_b",
            ],
            descending=[True, False, True, False, False],
        )
        .first()
    )


def evidence_count(scored_pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    return scored_pairs_df.group_by("pair_id").agg(
        pl.count("evidence_score").alias("evidence_count")
    )


def evidence_time(scored_pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    return scored_pairs_df.with_columns(
        evidence_time=pl.max_horizontal("event_time_a", "event_time_b").alias("evidence_time")
    )


def first_last_evidence_time(scored_pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    return scored_pairs_df.group_by("pair_id").agg(
        pl.min("evidence_time").alias("first_seen"), pl.max("evidence_time").alias("last_seen")
    )


def build_evidence_table(count_df: pl.LazyFrame, time_df: pl.LazyFrame) -> pl.LazyFrame:
    return (
        count_df.join(time_df, on="pair_id")
        .with_columns(
            top_reason=pl.when(pl.col("same_signal_type") > 0)
            .then(pl.lit("same_signal_type"))
            .when(pl.col("time_within_10_minutes") > 0)
            .then(pl.lit("time_within_10_minutes"))
            .when(pl.col("different_source_system") > 0)
            .then(pl.lit("different_source_system"))
            .when(pl.col("both_confidence_at_least_0_80") > 0)
            .then(pl.lit("both_confidence_at_least_0_80"))
            .when(pl.col("time_within_30_minutes") > 0)
            .then(pl.lit("time_within_30_minutes"))
            .otherwise(pl.lit("base_correlation"))
        )
        .group_by(["pair_id", "entity_id_a", "entity_id_b"])
        .agg(
            (
                pl.col("top_reason")
                .sort_by(
                    [
                        "evidence_score",
                        "same_signal_type",
                        "time_within_10_minutes",
                        "different_source_system",
                        "both_confidence_at_least_0_80",
                        "time_within_30_minutes",
                    ],
                    descending=True,
                )
                .first()
            ),
            pl.max("evidence_score").alias("max_evidence_score"),
            pl.count("evidence_score").alias("evidence_count"),
            pl.min("evidence_time").alias("first_seen"),
            pl.max("evidence_time").alias("last_seen"),
        )
    )


def add_evidence_to_pairs(pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    return pairs_df.join(
        build_evidence_table(evidence_count(pairs_df), evidence_time(pairs_df)),
        on="pair_id",
        how="left",
    )


def build_pairs_table(top_scored_pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame) -> pl.LazyFrame:
    counted_pairs_df = evidence_count(top_scored_pairs_df)
    timed_pairs_df = evidence_time(top_scored_pairs_df)
    evidence_table_df = build_evidence_table(counted_pairs_df, timed_pairs_df)
    # print(evidence_table_df.collect())
    evidence_table_df = add_display_names(evidence_table_df, entities_df)

    evidence_table_df = (
        evidence_table_df.with_columns(
            correlation_score=(
                pl.min_horizontal(
                    100, pl.col("max_evidence_score") + 5 * (pl.col("evidence_count") - 1)
                )
            )
        )
        .with_columns(
            strength=(
                pl.when(pl.col("correlation_score") >= 80)
                .then(pl.lit("HIGH"))
                .when(pl.col("correlation_score") >= 60)
                .then(pl.lit("MEDIUM"))
                .otherwise(pl.lit("LOW"))
            )
        )
        .sort(["correlation_score", "pair_id"], descending=[True, False])
    )
    pairs_table = evidence_table_df.drop("max_evidence_score").sort(
        ["correlation_score", "pair_id"], descending=[True, False]
    )

    return pairs_table


def add_display_names(pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame) -> pl.LazyFrame:
    """
    Assign display names to entity IDs in the pairs dataframe
    for both entity A and entity B entities
    """
    names_df = entities_df.select("entity_id", "display_name")
    return pairs_df.join(
        names_df.rename({"entity_id": "entity_id_a", "display_name": "display_name_a"}),
        on="entity_id_a",
        how="left",
    ).join(
        names_df.rename({"entity_id": "entity_id_b", "display_name": "display_name_b"}),
        on="entity_id_b",
        how="left",
    )


class RunSummary(TypedDict):
    total_rows: int
    valid_rows: int
    rejected_rows: int
    inactive_rows: int
    duplicate_rows: int
    started_at: str
    ended_at: str
    duration_seconds: float
    pair_count: int


def run_pipeline(
    entities_file: str | Path, observation_file: str | Path, output_dir: str | Path
) -> None:

    start_time = datetime.now(UTC)
    obs_df, obs_reject, total_rows = load_observation_file(observation_file)

    entities_df, _ = load_entity_file(entities_file)

    obs_df, unknown_obs = remove_unknown_entities(entities_df, obs_df)
    obs_df, inactive_obs = remove_inactive_entities(entities_df, obs_df)

    obs_df, dupe_obs = deduplicate_observations(obs_df)

    # Deliverable rejected_records.csv
    rejected_records_df = rejected_records(unknown_obs, obs_reject, output_dir)

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    top_scored_pairs_df = remove_lower_scores(scored_pairs_df)
    top_scored_pairs_df = add_evidence_to_pairs(top_scored_pairs_df)
    # Deliverable pair_evidence.json
    _ = pair_evidence_table(top_scored_pairs_df, entities_df, output_dir)

    # Build the final pairs table with evidence counts and times
    pairs_table = build_pairs_table(top_scored_pairs_df, entities_df)
    pairs_table.collect().write_csv(Path(output_dir) / "pairs.csv")

    end_time = datetime.now(UTC)
    # Deliverable run summary
    run_summary: RunSummary = {
        "valid_rows": obs_df.collect().shape[0],
        "rejected_rows": rejected_records_df.shape[0],
        "inactive_rows": inactive_obs.collect().shape[0],
        "duplicate_rows": dupe_obs,
        "total_rows": total_rows,
        "started_at": "",
        "ended_at": "",
        "duration_seconds": 0.0,
        "pair_count": 0,
    }
    run_summary["started_at"] = start_time.isoformat()
    run_summary["ended_at"] = end_time.isoformat()
    run_summary["duration_seconds"] = (end_time - start_time).total_seconds()
    run_summary["pair_count"] = pairs_table.collect().shape[0]

    with open(Path(output_dir) / "run_summary.json", "w") as f:
        json.dump(run_summary, f)

    print(json.dumps(run_summary))


if __name__ == "__main__":
    run_pipeline("data/entities.csv", "data/observations.csv", "output")

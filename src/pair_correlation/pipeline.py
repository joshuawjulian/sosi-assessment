from pathlib import Path

import polars as pl

from pair_correlation.inputs import process_entity_file, process_observation_file
from pair_correlation.outputs import rejected_records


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
        .filter(pl.col("entity_id_a") < pl.col("entity_id_b"))
        .filter((pl.col("event_time_a") - pl.col("event_time_b")).abs() <= pl.duration(minutes=30))
        .with_columns(pair_id=pl.format("{}__{}", pl.col("entity_id_a"), pl.col("entity_id_b")))
    )
    return pairs.rename({"batch_id_a": "batch_id", "site_a": "site"})


def score_pairs(pairs_df: pl.LazyFrame) -> pl.LazyFrame:
    pairs_scored = pairs_df.with_columns(
        base_correlation=pl.lit(40),
        same_signal_type=pl.when(pl.col("signal_type_a") == pl.col("signal_type_b"))
        .then(pl.lit(20))
        .otherwise(0),
        different_system=pl.when(pl.col("source_system_a") != pl.col("source_system_b"))
        .then(pl.lit(15))
        .otherwise(0),
        time_within_10min=pl.when(
            (pl.col("event_time_a") - pl.col("event_time_b")).abs() <= pl.duration(minutes=10)
        )
        .then(pl.lit(15))
        .otherwise(0),
        time_within_30min=pl.when(
            (pl.col("event_time_a") - pl.col("event_time_b")).abs() <= pl.duration(minutes=30),
            (pl.col("event_time_a") - pl.col("event_time_b")).abs() > pl.duration(minutes=10),
        )
        .then(pl.lit(5))
        .otherwise(0),
        both_confidence_at_least_80=pl.when(
            (pl.col("confidence_a") >= 0.8) & (pl.col("confidence_b") >= 0.8)
        )
        .then(pl.lit(10))
        .otherwise(0),
    )
    pairs_scored = pairs_scored.with_columns(
        evidence_score=(
            pl.col("base_correlation")
            + pl.col("same_signal_type")
            + pl.col("different_system")
            + pl.col("time_within_10min")
            + pl.col("time_within_30min")
            + pl.col("both_confidence_at_least_80")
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


def evidence_table(count_df: pl.LazyFrame, time_df: pl.LazyFrame) -> pl.LazyFrame:
    return (
        count_df.join(time_df, on="pair_id")
        .group_by("pair_id")
        .agg(
            pl.count("evidence_score").alias("evidence_count"),
            pl.min("evidence_time").alias("first_seen"),
            pl.max("evidence_time").alias("last_seen"),
        )
    )


def run_pipeline(observation_file: str | Path, entities_file: str | Path) -> pl.LazyFrame:
    obs_df, obs_reject = process_observation_file(observation_file)
    entities_df, entities_reject = process_entity_file(entities_file)

    obs_df, unknown_obs = remove_unknown_entities(entities_df, obs_df)
    obs_df, inactive_obs = remove_inactive_entities(entities_df, obs_df)

    print(rejected_records(unknown_obs, obs_reject).collect())

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    filtered_pairs_df = remove_lower_scores(scored_pairs_df)
    counted_pairs_df = evidence_count(filtered_pairs_df)
    timed_pairs_df = evidence_time(filtered_pairs_df)
    first_last_df = first_last_evidence_time(timed_pairs_df)
    return evidence_table(counted_pairs_df, timed_pairs_df)


if __name__ == "__main__":
    run_pipeline("data/observations.csv", "data/entities.csv")

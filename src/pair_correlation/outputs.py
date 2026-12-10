from pathlib import Path

import polars as pl

from pair_correlation.aggregation import (
    add_display_names,
    build_evidence_table,
    evidence_count,
    evidence_time,
)


def build_rejected_records(
    unknown_obs: pl.LazyFrame,
    obs_reject: pl.LazyFrame,
) -> pl.DataFrame:
    unknown_obs = unknown_obs.select(["index", "observation_id", "category", "reason"])
    obs_reject = obs_reject.select(["index", "observation_id", "category", "reason"])
    rejected_df = pl.concat([unknown_obs, obs_reject]).collect().sort("index")
    return rejected_df


def build_pair_evidence(pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame) -> pl.LazyFrame:
    score_comp_cols = [
        "base_correlation",
        "same_signal_type",
        "different_source_system",
        "time_within_10_minutes",
        "time_within_30_minutes",
        "both_confidence_at_least_0_80",
    ]
    pair_cols = [
        "batch_id",
        "site",
        "event_time_a",
        "event_time_b",
        "time_diff_min",
    ]
    pairs_df = pairs_df.with_columns(
        time_diff_min=pl.col("time_diff").dt.total_minutes(fractional=True)
    )

    json_lf = (
        pairs_df.group_by(
            [
                "pair_id",
                "entity_id_a",
                "entity_id_b",
            ]
        )
        .agg(
            evidence=pl.struct(
                "observation_id_a",
                "observation_id_b",
                "evidence_score",
                "evidence_time",
                *pair_cols,
                score_components=pl.struct(score_comp_cols),
            ).sort_by("batch_id"),
        )
        .sort(["pair_id"], descending=False)
    )
    return json_lf


def build_pairs_table(top_scored_pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame) -> pl.LazyFrame:
    counted_pairs_df = evidence_count(top_scored_pairs_df)
    timed_pairs_df = evidence_time(top_scored_pairs_df)
    evidence_table_df = build_evidence_table(counted_pairs_df, timed_pairs_df)
    # print(evidence_table_df.collect())
    evidence_table_df = add_display_names(evidence_table_df, entities_df)

    evidence_table_df = evidence_table_df.with_columns(
        correlation_score=(
            pl.min_horizontal(
                100, pl.col("max_evidence_score") + 5 * (pl.col("evidence_count") - 1)
            )
        )
    ).with_columns(
        strength=(
            pl.when(pl.col("correlation_score") >= 80)
            .then(pl.lit("HIGH"))
            .when(pl.col("correlation_score") >= 60)
            .then(pl.lit("MEDIUM"))
            .otherwise(pl.lit("LOW"))
        )
    )
    pairs_table = evidence_table_df.drop("max_evidence_score").sort(
        ["correlation_score", "pair_id"], descending=[True, False]
    )

    return pairs_table


def write_output(pairs_table: pl.DataFrame, output_file: str | Path) -> None:
    pairs_table.write_csv(output_file)

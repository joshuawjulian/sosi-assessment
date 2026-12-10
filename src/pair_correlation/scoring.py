import polars as pl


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

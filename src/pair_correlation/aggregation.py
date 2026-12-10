import polars as pl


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

from pathlib import Path

import polars as pl


def rejected_records(
    unknown_obs: pl.LazyFrame, obs_reject: pl.LazyFrame, output_dir: str | Path
) -> pl.DataFrame:
    unknown_obs = unknown_obs.select(["index", "observation_id", "category", "reason"])
    obs_reject = obs_reject.select(["index", "observation_id", "category", "reason"])
    rejected_df = pl.concat([unknown_obs, obs_reject]).collect()
    rejected_df.write_csv(Path(output_dir) / "rejected_records.csv")
    return rejected_df


def pair_evidence_table(
    pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame, output_dir: str | Path
) -> pl.DataFrame:
    score_columns = [
        "base_correlation",
        "same_signal_type",
        "different_source_system",
        "time_within_10_minutes",
        "time_within_30_minutes",
        "both_confidence_at_least_0_80",
        "evidence_score",
    ]
    columns = [
        "batch_id",
        "pair_id",
        "observation_id_a",
        "entity_id_a",
        "observation_id_b",
        "entity_id_b",
        "site",
        "event_time_a",
        "event_time_b",
        "time_diff_min",
        *score_columns,
    ]
    pairs_df = pairs_df.with_columns(
        time_diff_min=pl.col("time_diff").dt.total_minutes(fractional=True)
    )
    evidence_df = pairs_df.select(columns).collect()
    evidence_df.write_csv(Path(output_dir) / "pair_evidence.csv")
    return evidence_df


def write_output(pairs_table: pl.DataFrame, output_file: str | Path) -> None:
    pairs_table.write_csv(output_file)

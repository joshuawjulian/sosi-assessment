from pathlib import Path

import polars as pl


def rejected_records(
    unknown_obs: pl.LazyFrame, obs_reject: pl.LazyFrame, output_dir: str | Path
) -> pl.DataFrame:
    unknown_obs = unknown_obs.select(["index", "observation_id", "category", "reason"])
    obs_reject = obs_reject.select(["index", "observation_id", "category", "reason"])
    rejected_df = pl.concat([unknown_obs, obs_reject]).collect().sort("index")
    rejected_df.write_csv(Path(output_dir) / "rejected_records.csv")
    return rejected_df


def pair_evidence_table(
    pairs_df: pl.LazyFrame, entities_df: pl.LazyFrame, output_dir: str | Path
) -> pl.DataFrame:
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
    json_df = json_lf.collect()
    json_df.write_json(Path(output_dir) / "pair_evidence.json")
    return json_df


def write_output(pairs_table: pl.DataFrame, output_file: str | Path) -> None:
    pairs_table.write_csv(output_file)

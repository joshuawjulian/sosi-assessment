import polars as pl


def normalize_entity(entity_df: pl.LazyFrame) -> pl.LazyFrame:
    df = entity_df.with_columns(
        [
            pl.col("entity_id_raw")
            .str.strip_chars()
            .replace("", None)
            .str.to_uppercase()
            .alias("entity_id"),
            pl.col("active_raw")
            .str.strip_chars()
            .replace("", None)
            .str.to_lowercase()
            .replace_strict({"true": True, "false": False}, default=None)
            .alias("active"),
            pl.col("entity_type_raw")
            .str.strip_chars()
            .replace("", None)
            .str.to_uppercase()
            .alias("entity_type"),
            pl.col("display_name_raw").str.strip_chars().replace("", None).alias("display_name"),
        ]
    )
    return df


def normalize_observation(observation_df: pl.LazyFrame) -> pl.LazyFrame:
    df = observation_df.with_columns(
        [
            pl.col(
                [
                    "observation_id_raw",
                    "batch_id_raw",
                    "entity_id_raw",
                    "site_raw",
                    "signal_type_raw",
                    "source_system_raw",
                ]
            )
            .str.strip_chars()
            .replace("", None)
            .str.to_uppercase()
            .name.map(lambda c: c.removesuffix("_raw")),
            pl.col("event_time_raw")
            .str.strip_chars()
            .str.to_datetime("%Y-%m-%dT%H:%M:%S%#z", strict=False)
            .alias("event_time"),
            pl.col("confidence_raw")
            .str.strip_chars()
            .cast(pl.Float64, strict=False)
            .alias("confidence"),
        ]
    )

    return df

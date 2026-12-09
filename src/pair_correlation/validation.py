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


def process_entity(entity_df: pl.LazyFrame) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    df = entity_df.with_columns(
        category=pl.when(pl.col("active").is_null())
        .then(pl.lit("misformed_active"))
        .when(pl.col("entity_id").is_null())
        .then(pl.lit("no_entity_id"))
        .when(pl.col("display_name").is_null())
        .then(pl.lit("no_display_name"))
        .when(pl.col("entity_type").is_null())
        .then(pl.lit("no_entity_type"))
        .otherwise(None)
    )

    all_cols: list[str] = [
        "entity_id",
        "display_name",
        "entity_type",
        "active",
    ]

    accept = df.filter(pl.col("category").is_null()).select(pl.col("index", *all_cols))

    reasons = {
        "misformed_active": "Active column is misformed",
        "no_entity_id": "Entity ID is missing",
        "no_display_name": "Display name is missing",
        "no_entity_type": "Entity type is missing",
    }

    reject = (
        df.filter(pl.col("category").is_not_null())
        .select(
            pl.col("index"),
            pl.col("entity_id_raw").alias("entity_id"),
            pl.col("display_name_raw").alias("display_name"),
            pl.col("entity_type_raw").alias("entity_type"),
            pl.col("active_raw").alias("active"),
            pl.col("category"),
        )
        .with_columns(reason=pl.col("category").replace_strict(reasons, default=None))
    )
    return accept, reject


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


def process_observation(observation_df: pl.LazyFrame) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    all_cols: list[str] = [
        "observation_id",
        "batch_id",
        "entity_id",
        "site",
        "signal_type",
        "source_system",
        "event_time",
        "confidence",
    ]

    observation_df = observation_df.with_columns(
        category=pl.when(pl.col("event_time").is_null())
        .then(pl.lit("misformed_event_time"))
        .when(pl.col("observation_id").is_null())
        .then(pl.lit("no_observation_id"))
        .when(pl.col("batch_id").is_null())
        .then(pl.lit("no_batch_id"))
        .when(pl.col("entity_id").is_null())
        .then(pl.lit("no_entity_id"))
        .when(pl.col("site").is_null())
        .then(pl.lit("no_site"))
        .when(pl.col("signal_type").is_null())
        .then(pl.lit("no_signal_type"))
        .when(pl.col("source_system").is_null())
        .then(pl.lit("no_source_system"))
        .when(pl.col("confidence").is_null())
        .then(pl.lit("malformed_confidence"))
        .when(~(pl.col("confidence").is_between(0, 1)))
        .then(pl.lit("confidence_out_of_range"))
        .otherwise(None)
    )

    accept = observation_df.filter(pl.col("category").is_null()).select(pl.col("index", *all_cols))

    reasons = {
        "misformed_event_time": "Event time column is misformed",
        "no_observation_id": "Observation ID is missing",
        "no_batch_id": "Batch ID is missing",
        "no_entity_id": "Entity ID is missing",
        "no_site": "Site is missing",
        "no_signal_type": "Signal type is missing",
        "no_source_system": "Source system is missing",
        "malformed_confidence": "Confidence column is misformed",
        "confidence_out_of_range": "Confidence is out of range",
    }

    reject = (
        observation_df.filter(pl.col("category").is_not_null())
        .select(
            pl.col("index"),
            pl.col("observation_id_raw").alias("observation_id"),
            pl.col("batch_id_raw").alias("batch_id"),
            pl.col("entity_id_raw").alias("entity_id"),
            pl.col("site_raw").alias("site"),
            pl.col("signal_type_raw").alias("signal_type"),
            pl.col("source_system_raw").alias("source_system"),
            pl.col("event_time_raw").alias("event_time"),
            pl.col("confidence_raw").alias("confidence"),
            pl.col("category").alias("category"),
        )
        .with_columns(reason=pl.col("category").replace_strict(reasons, default=None))
    )

    return accept, reject

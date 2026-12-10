import polars as pl


def validate_entity(entity_df: pl.LazyFrame) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    df = entity_df.with_columns(
        category=pl.when(pl.col("active").is_null())
        .then(pl.lit("malformed_active"))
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
        "malformed_active": "Active column is malformed",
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


def validate_observation(observation_df: pl.LazyFrame) -> tuple[pl.LazyFrame, pl.LazyFrame]:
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
        .then(pl.lit("malformed_event_time"))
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
        "malformed_event_time": "Event time column is malformed",
        "no_observation_id": "Observation ID is missing",
        "no_batch_id": "Batch ID is missing",
        "no_entity_id": "Entity ID is missing",
        "no_site": "Site is missing",
        "no_signal_type": "Signal type is missing",
        "no_source_system": "Source system is missing",
        "malformed_confidence": "Confidence column is malformed",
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

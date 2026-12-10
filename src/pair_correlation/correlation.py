import polars as pl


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

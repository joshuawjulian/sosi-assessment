import polars as pl


def rejected_records(unknown_obs: pl.LazyFrame, obs_reject: pl.LazyFrame) -> pl.LazyFrame:
    unknown_obs = unknown_obs.select(["index", "observation_id", "category", "reason"])
    obs_reject = obs_reject.select(["index", "observation_id", "category", "reason"])
    return pl.concat([unknown_obs, obs_reject])

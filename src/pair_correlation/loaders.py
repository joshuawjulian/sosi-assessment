from pathlib import Path

import polars as pl

from pair_correlation.normalize import (
    normalize_entity,
    normalize_observation,
)
from pair_correlation.validation import (
    validate_entity,
    validate_observation,
)


def load_entity_file(path: str | Path) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    df = pl.scan_csv(path, infer_schema=False).select(pl.all().name.suffix("_raw")).with_row_index()
    df = normalize_entity(df)
    return validate_entity(df)


def load_observation_file(path: str | Path) -> tuple[pl.LazyFrame, pl.LazyFrame, int]:
    df = pl.scan_csv(path, infer_schema=False).select(pl.all().name.suffix("_raw")).with_row_index()
    total_rows = df.select(pl.len()).collect().item()
    df = normalize_observation(df)
    accept, reject = validate_observation(df)
    return accept, reject, total_rows

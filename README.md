# SOSI assessment - Pair Correlation

A deterministic Python ETL Pipeline.

## Requirements

- Python 3.14+
- polars
- pytest
- ruff
- mypy
- uv

All you really need is uv and internet access; uv will install everything else.

## Setup

### Install uv

On Linux/MacOS
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```
On Windows
```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

### Input Files

Place the supplied files in the `data` folder:

- `entities.csv`
- `observations.csv`

### uv sync

```bash
uv sync
```

## Demo

```bash
uv run pair-correlation
```

## Optional Flags

```
--entities <FilePath>
--observations <FilePath>
--output-dir <Path>
```

## Quality command

Run this to keep quality high. It will format files in place.

```bash
#!/usr/bin/env bash
set -euo pipefail
uv run ruff check .
uv run ruff format .
uv run mypy src tests
uv run pytest
```

Output should mirror

```
./check.sh 
All checks passed!
15 files left unchanged
Success: no issues found in 13 source files
.......................                                                                                                                                                                                                                                                            [100%]
23 passed in 0.92s
```

## Test

```bash
uv run pytest
```

## Architecture

### File Overview

| file | Overview |
| --- | --- |
| loaders.py      | read CSVs (I/O boundary) |
| normalize.py    | trim / uppercase / parse |
| validation.py   | reject rules, unknown, inactive, + dedup |
| correlation.py  | make_pairs |
| scoring.py      | score_pairs, remove_lower_scores, top_reason |
| aggregation.py  | pair-level table (count, first/last, score, strength, names) |
| outputs.py      | shape frames into the 3 of the 4 output contracts |
| pipeline.py     | run_pipeline - wires the stages together - summarizes run (RunSummary)|
| cli.py          | args -> config -> run_pipeline |

### Pipeline

**Loading**

`entities.csv` and `observations.csv` are read into a polars LazyFrame.

**Normalize**
- String normalization by stripping whitespace
- String identifiers normalized to uppercase
- Boolean normalization
- Observation timestamps parsed from string to timezone-aware UTC `datetime`

**Validate**
- Rejects entities with missing: entity_id, display_name, entity_type
- Rejects entities with malformed: active
- Rejects observations with missing: batch_id, entity_id, site, signal_type, source_system
- Rejects observations with malformed: event_time, confidence (outside of [0, 1])
- Rejects observations with unknown entities
- Excludes and counts observations with inactive entities
- Later valid duplicate observations are counted and excluded

**Correlate**
- Self-joins the observations, creating pairs within the same batch and the same normalized site
- Creates a `pair_id` from both entity IDs, sorted lexicographically and joined with `__`
- Filters so all pairs reference different active entities and occur no more than 30 minutes apart

**Score**
- Scores pairs based on:

| Condition | Points |
| --- | --- |
| Base score after all correlation conditions are satisfied     | 40 |
| Same signal_type                                              | +20 |
| Different source_system values                                | +15 |
| Time difference is 10 minutes or less                         | +15 |
| Time difference is more than 10 and no more than 30 minutes   | +5 |
| Both confidence values are at least 0.80                      | +10 |

**Aggregation**
- One evidence row per (batch_id, pair_id)
- `evidence_count`: number of batches with evidence for this pair
- Ordered by `evidence_score` (higher is better). Ties are broken deterministically, in order, by time difference between observations (smaller is better), time of the later observation, i.e. `evidence_time` (later is better), and then the observation-ID tuple (smaller is better)
- Creates a `correlation_score` based on min(100, highest retained evidence score + 5 * (evidence_count-1))
- Creates a `strength` based on the `correlation_score` - HIGH 80-100, MEDIUM 60-79, LOW below 60
- Order of final pairs will be by `correlation_score` descending, then `pair_id` ascending for ties.
- `top_reason` is the highest-value earned reason from the top-ranked evidence row. Ties will be broken in this order: "same_signal_type", "time_within_10_minutes", "different_source_system", "both_confidence_at_least_0_80", "time_within_30_minutes", "base_correlation"

**Outputs**
- Create the four required outputs.
- pairs.csv, pair_evidence.json, rejected_records.csv, run_summary.json

### Output File Shape

**`pairs.csv`**

One row per final unordered entity pair containing:

- pair ID
- entity IDs
- entity display names
- evidence count
- first seen timestamp
- last seen timestamp
- correlation score
- strength
- top reason

**`pair_evidence.json`**

Retained batch-level evidence grouped by pair, including:

- batch ID
- observation IDs
- observation timestamps
- site
- time difference
- evidence timestamp
- score components
- evidence score

**`rejected_records.csv`**

Records rejected during validation, including:

- observation ID
- rejection category
- human-readable reason

**`run_summary.json`**

Pipeline execution summary containing:

- total observation rows
- valid processed rows
- rejected rows
- inactive rows
- duplicate rows
- final pair count
- start timestamp
- completion timestamp

## Assumptions

- rejected_records covers observations only as per the identifier column.
- all timestamps must be carry UTC offset
- uknown entities is checked before inactive
- top_reason comes from top ranked evidence row


## Known Limitations

Pair generation is currently quadratic (per batch/site grouping). I would need to work with windowing (described below) to help ease the compute on this generation.

A failure mid-pipeline requires rerunning the entire pipeline. At the size we are working with here, that is reasonable, but at a larger scale it would need to be remedied. This could be done by saving state in a file and saving progress of run a database, allowing for an ETL run to pick up mid stream.

I leverage the file input order as an index, and on larger-scale systems there may be no guarantee of row order. A sortable key would be required. This specifically applies to deduplicating observations, as I take the first valid row in row order and exclude the others.

The implementation, even with optimizations, ends up loading the DataFrames into memory. run_pipeline calls collect() five times. The fix is to either collect_all or streaming sinks.

Duplicate entity_ids are not handled. The timestamp format is strict and fragile. 


## Tradeoffs

I deliberately didn't use pydantic at the data/csv I/O boundary. Pydantic is used to validate run configuration. Record validation is done via vectorized Polars expressions instead of per row in a pydantic model. My intention was to show the ability to scale.

Pair creation is a self-join, which is O(n^2). In a memory-constrained environment, we could use windowing to work with much larger data.

## Idempotency

Except for the RunSummary timestamps, reruns produce identical outputs due to deterministic tie-breaking and sorting. In this project, that means rerunning only costs compute. Outputs are overwritten, not appended, so a retry replaces the output instead of duplicating it.

## Orchestration

Each stage of the pipeline is a task with dependencies. In a more sophisticated system, we could verify stage progress before progressing with retries.

Keeping the modules separate and as functionally pure as possible allows them to be safely rerun. I utilize a centralized orchestrator (`run_pipeline`) to ensure the pipeline runs end to end without manual babysitting. Reconciliation after a stage can also be used to stop when the error occurs, instead of downstream. Something as simple as comparing rows in vs. rows out in a stage could be useful for a pipeline to abort or retry a stage.

If we were partitioning data in order to reduce compute, we may have to wait for another batch within the stage to finish. Cross-batch aggregation is a barrier that orchestration keeps sequenced.

## Partitioning

With batches and sites being subunits, we can leverage them by splitting on batch and site and distributing the work. Pair creation allows this because pairs are unique to a batch and site. We can further reduce compute in this product by doing the observation dedup step first, before starting any other work.

## Petabyte/HPC

The immediate first step is moving out of CSV files and into something columnar, like Parquet.

**Windowing:** Window big data at smart junctions where reconciliation is cheap, and distribute it to engines. The self join to create pairs can be windowed.

As above, partition by batch and site. Outside of aggregation across batches, there is no cross-pollination between batch/site pairs.

## API Separation

The ETL pipeline writes a new read-only versioned snapshot. The API then atomically swaps to the new table, and any old cache is invalidated. A background process would then clean up the old disk and memory.

## Production Hardening

This would essentially address limitations first. A key for ingested rows, check point saving, streaming sinks, windows over data, columnar file format and more heavy use of logging for tracking problems.

## AI/LLM Usage and Coaching

I want to be clear about the usage of Claude Opus. It was used in various functions. I wrote all implementation and test code. Claude acted as a reference for documentation syntax and API, in much the same way Google use to be the standard for that. It was never used as "Here the problem, write the code for me". Claude was also used in various admin roles such as pulling all the function names in my test cases so they could be laid out against the required automated tests (see annex)

## Time spent

~4 hours to get initial understanding and pipeline working  
~2 writing tests  
~3 refactoring code and readme

~9 hours total between 8 - 10 december

## .devcontainer files

The .devcontainer files where copied over from another project.

## Annex

### Required automated tests
- Canonical unordered pair creation. 
  - `test_pipeline.py::test_make_pairs`
- Exactly 10-minute and exactly 30-minute boundaries. 
  - `test_pipeline.py::test_pair_scores_time_boundary_10_minutes`
  - `test_pipeline.py::test_pair_scores_time_boundary_30_minutes`
  - `test_pipeline.py::test_make_pairs_time`
  - `test_pipeline.py::test_pair_10_min_boundary`
- No pair when the time difference exceeds 30 minutes. 
  - `test_pipeline.py::test_make_pairs_time`
  - `test_pipeline.py::test_pair_scores_time_boundary_30_minutes`
- Inactive entity exclusion. 
  - `test_pipeline.py::test_remove_inactive_entities`
  - `test_pipeline.py::test_remove_unknown_inactive_entities`
- Duplicate observation handling. 
  - `test_pipeline.py::test_deduplicate_observations`
- At least one invalid-record rejection. 
  - `test_entity_input.py::test_entity_reject`
  - `test_entity_input.py::test_entity_reject_active`
  - `test_pipeline.py::test_remove_unknown_entities`
- One known evidence-score calculation. 
  - `test_pipeline.py::test_pair_scores`
- Pair aggregation across two batches. 
  - `test_pipeline.py::test_evidence_count`
  - `test_pipeline.py::test_first_last_evidence_time`
- Deterministic tie-breaking for equal-scoring evidence. 
  - `test_pipeline.py::test_tie_breaking`
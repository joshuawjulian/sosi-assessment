import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

from pair_correlation.aggregation import add_evidence_to_pairs
from pair_correlation.correlation import make_pairs
from pair_correlation.loaders import load_entity_file, load_observation_file
from pair_correlation.outputs import build_pair_evidence, build_pairs_table, build_rejected_records
from pair_correlation.scoring import remove_lower_scores, score_pairs
from pair_correlation.validation import (
    deduplicate_observations,
    remove_inactive_entities,
    remove_unknown_entities,
)


class RunSummary(TypedDict):
    total_rows: int
    valid_rows: int
    rejected_rows: int
    inactive_rows: int
    duplicate_rows: int
    started_at: str
    ended_at: str
    duration_seconds: float
    pair_count: int


def run_pipeline(
    entities_file: str | Path, observation_file: str | Path, output_dir: str | Path
) -> None:

    start_time = datetime.now(UTC)
    obs_df, obs_reject, total_rows = load_observation_file(observation_file)

    entities_df, _ = load_entity_file(entities_file)

    obs_df, unknown_obs = remove_unknown_entities(entities_df, obs_df)
    obs_df, inactive_obs = remove_inactive_entities(entities_df, obs_df)
    obs_df, dupe_obs = deduplicate_observations(obs_df)

    # Deliverable rejected_records.csv
    rejected_records_df = build_rejected_records(unknown_obs, obs_reject)
    rejected_records_df.write_csv(Path(output_dir) / "rejected_records.csv")

    pairs_df = make_pairs(obs_df)
    scored_pairs_df = score_pairs(pairs_df)
    top_scored_pairs_df = remove_lower_scores(scored_pairs_df)
    top_scored_pairs_df = add_evidence_to_pairs(top_scored_pairs_df)

    # Deliverable pair_evidence.json
    pair_evidence_df = build_pair_evidence(top_scored_pairs_df, entities_df)
    pair_evidence_df.collect().write_json(Path(output_dir) / "pair_evidence.json")

    # Build the final pairs table with evidence counts and times
    pairs_table = build_pairs_table(top_scored_pairs_df, entities_df)
    pairs_table.collect().write_csv(Path(output_dir) / "pairs.csv")

    end_time = datetime.now(UTC)
    # Deliverable run summary
    run_summary: RunSummary = {
        "valid_rows": obs_df.collect().shape[0],
        "rejected_rows": rejected_records_df.shape[0],
        "inactive_rows": inactive_obs.collect().shape[0],
        "duplicate_rows": dupe_obs,
        "total_rows": total_rows,
        "started_at": "",
        "ended_at": "",
        "duration_seconds": 0.0,
        "pair_count": 0,
    }
    run_summary["started_at"] = start_time.isoformat()
    run_summary["ended_at"] = end_time.isoformat()
    run_summary["duration_seconds"] = (end_time - start_time).total_seconds()
    run_summary["pair_count"] = pairs_table.collect().shape[0]

    # Write the run summary to a JSON file
    with open(Path(output_dir) / "run_summary.json", "w") as f:
        json.dump(run_summary, f)

    print(json.dumps(run_summary))


if __name__ == "__main__":
    run_pipeline("data/entities.csv", "data/observations.csv", "output")

import argparse
import json
import logging
from collections.abc import Sequence
from pathlib import Path

from pydantic import BaseModel, ConfigDict, FilePath, ValidationError

from pair_correlation.pipeline import run_pipeline

log = logging.getLogger(__name__)


class RunConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    entities_file: FilePath
    observation_file: FilePath
    output_dir: Path


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="pair-correlation", description="Run the pair-correlation ETL."
    )
    parser.add_argument("--entities", type=Path, default=Path("data/entities.csv"))
    parser.add_argument("--observations", type=Path, default=Path("data/observations.csv"))
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )

    try:
        config = RunConfig(
            entities_file=args.entities,
            observation_file=args.observations,
            output_dir=args.output_dir,
        )
        config.output_dir.mkdir(parents=True, exist_ok=True)

        run_pipeline(
            entities_file=config.entities_file,
            observation_file=config.observation_file,
            output_dir=config.output_dir,
        )
        with open(config.output_dir / "run_summary.json") as f:
            summary = json.load(f)
    except ValidationError as exc:
        log.error("invalid configuration: %s", exc)
        return 2
    except Exception as exc:
        log.error("run failed: %s", exc)
        return 1

    log.info(f"run complete pairs={summary['pair_count']} rejected={summary['rejected_rows']}")
    log.info(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

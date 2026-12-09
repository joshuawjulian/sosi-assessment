from datetime import UTC, datetime
from pathlib import Path

from pair_correlation.loaders import load_observation_file

OBSERVATION_HEADER = (
    "observation_id,batch_id,entity_id,event_time,site,signal_type,source_system,confidence"
)


def test_normalize_observation(tmp_path: Path) -> None:
    normalized_observation_csv = (
        "\n".join(
            [
                OBSERVATION_HEADER,
                "   o1  ,    B1    ,    e1  ,   2024-06-01T12:00:00Z   ,Site_A, RF ,SENSOR_B,  0.9",
            ]
        )
        + "\n"
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(normalized_observation_csv)

    accept, reject, total_rows = load_observation_file(csv_path)
    print(reject.collect())
    print(total_rows)
    row = accept.collect().row(0, named=True)
    assert row["observation_id"] == "O1"
    assert row["batch_id"] == "B1"
    assert row["entity_id"] == "E1"
    assert row["event_time"] == datetime(2024, 6, 1, 12, 0, tzinfo=UTC)
    assert row["site"] == "SITE_A"
    assert row["signal_type"] == "RF"
    assert row["source_system"] == "SENSOR_B"
    assert row["confidence"] == 0.9

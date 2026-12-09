from pathlib import Path
from textwrap import dedent

from pair_correlation.inputs import process_entity_file

ENTITY_HEADER = "entity_id,display_name,entity_type,active"


def test_normalize_entity(tmp_path: Path) -> None:
    normalized_entity_csv = dedent(
        f"""{ENTITY_HEADER}
        A1 ,Alpha,TYPE1,true
        a2 , Beta , TYPE2 , false
        """
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(normalized_entity_csv)

    accept, _ = process_entity_file(csv_path)
    row = accept.collect().row(0, named=True)
    assert row["entity_id"] == "A1"
    assert row["display_name"] == "Alpha"
    assert row["entity_type"] == "TYPE1"
    assert row["active"] is True

    row = accept.collect().row(1, named=True)
    assert row["entity_id"] == "A2"
    assert row["display_name"] == "Beta"
    assert row["entity_type"] == "TYPE2"
    assert row["active"] is False


def test_entity_reject(tmp_path: Path) -> None:
    reject_entity_csv = dedent(
        f"""{ENTITY_HEADER}
        ,Alpha,TYPE1,true
        a2 ,, TYPE2 , false
        a3 ,Gamma,,true
        """
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(reject_entity_csv)

    _, reject = process_entity_file(csv_path)
    row = reject.collect().row(0, named=True)
    print(reject.collect())
    assert row["category"] == "no_entity_id"

    row = reject.collect().row(1, named=True)
    assert row["category"] == "no_display_name"

    row = reject.collect().row(2, named=True)
    assert row["category"] == "no_entity_type"


def test_entity_reject_active(tmp_path: Path) -> None:
    reject_entity_csv = dedent(
        f"""{ENTITY_HEADER}
        a4 ,Delta,TYPE4,
        """
    )
    csv_path = tmp_path / "input.csv"
    csv_path.write_text(reject_entity_csv)

    _, reject = process_entity_file(csv_path)
    row = reject.collect().row(0, named=True)
    assert row["category"] == "misformed_active"

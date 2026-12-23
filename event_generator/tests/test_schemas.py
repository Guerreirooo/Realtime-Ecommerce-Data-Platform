import json
from pathlib import Path

from event_generator.schemas import build_schemas, export_schemas

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_one_schema_per_event_type() -> None:
    assert set(build_schemas()) == {
        "order_created",
        "payment_completed",
        "order_cancelled",
        "order_refunded",
    }


def test_export_writes_valid_json_files(tmp_path: Path) -> None:
    paths = export_schemas(tmp_path)

    assert len(paths) == 4
    for path in paths:
        assert "event_id" in json.loads(path.read_text(encoding="utf-8"))["properties"]


def test_committed_schemas_are_up_to_date() -> None:
    for name, schema in build_schemas().items():
        committed = REPO_ROOT / "schemas" / f"{name}.schema.json"
        assert json.loads(committed.read_text(encoding="utf-8")) == schema, (
            "run: python -m event_generator schemas"
        )

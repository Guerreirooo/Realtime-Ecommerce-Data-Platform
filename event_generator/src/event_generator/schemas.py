"JSON Schema of every event, keyed by event_type."

import json
from pathlib import Path
from typing import Any

from event_generator.models import EVENT_MODELS


def build_schemas() -> dict[str, dict[str, Any]]:
    return {
        model.model_fields["event_type"].default: model.model_json_schema(mode="serialization")
        for model in EVENT_MODELS
    }


def export_schemas(directory: Path) -> list[Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for name, schema in build_schemas().items():
        path = directory / f"{name}.schema.json"
        text = json.dumps(schema, indent=2, sort_keys=True) + "\n"
        path.write_text(text, encoding="utf-8", newline="\n")
        paths.append(path)
    return paths

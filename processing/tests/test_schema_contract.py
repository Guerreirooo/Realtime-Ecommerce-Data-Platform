import json
import os
import unittest
from pathlib import Path

from processing.schemas import EVENT_SCHEMA


class SchemaContractTest(unittest.TestCase):
    def test_spark_schema_has_exactly_the_fields_of_the_event_contracts(self) -> None:
        schemas_dir = Path(os.environ.get("SCHEMAS_DIR", "/schemas"))
        files = sorted(schemas_dir.glob("*.schema.json"))
        self.assertEqual(len(files), 4, f"expected 4 JSON Schemas in {schemas_dir}")

        contract_fields: set[str] = set()
        for file in files:
            contract_fields |= set(json.loads(file.read_text(encoding="utf-8"))["properties"])

        spark_fields = {field.name for field in EVENT_SCHEMA.fields}
        self.assertEqual(spark_fields, contract_fields)


if __name__ == "__main__":
    unittest.main()

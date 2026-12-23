from pathlib import Path

import pytest

from event_generator.cli import main
from event_generator.models import EVENT_ADAPTER


def test_generate_prints_valid_json_lines(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["generate", "--orders", "5", "--seed", "1"])

    lines = capsys.readouterr().out.splitlines()
    assert exit_code == 0
    assert len(lines) >= 5
    for line in lines:
        EVENT_ADAPTER.validate_json(line)


def test_generate_writes_to_file(tmp_path: Path) -> None:
    output = tmp_path / "out" / "events.jsonl"

    main(["generate", "--orders", "3", "--seed", "1", "--output", str(output)])

    assert len(output.read_text(encoding="utf-8").splitlines()) >= 3


def test_schemas_command_exports_files(tmp_path: Path) -> None:
    assert main(["schemas", "--out", str(tmp_path)]) == 0
    assert len(list(tmp_path.glob("*.schema.json"))) == 4


def test_zero_orders_is_rejected() -> None:
    with pytest.raises(SystemExit):
        main(["generate", "--orders", "0"])

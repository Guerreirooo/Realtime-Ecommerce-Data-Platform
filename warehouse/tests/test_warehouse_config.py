import pytest

from warehouse.config import PostgresSettings


def test_password_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)

    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        PostgresSettings.from_env()


def test_defaults_point_to_the_local_container(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_USER"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")

    settings = PostgresSettings.from_env()

    assert (settings.host, settings.port) == ("localhost", 5432)
    assert (settings.dbname, settings.user) == ("ecommerce", "ecommerce")


def test_environment_overrides_the_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")
    monkeypatch.setenv("POSTGRES_PORT", "6543")

    assert PostgresSettings.from_env().port == 6543


def test_conninfo_fixes_the_session_time_zone_to_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "pass word")

    conninfo = PostgresSettings.from_env().conninfo()

    assert "timezone=UTC" in conninfo
    assert "'pass word'" in conninfo

import pytest

from shop import services


@pytest.fixture(autouse=True)
def shop_in_tmp(tmp_path, monkeypatch):
    monkeypatch.setattr(services, "DATA", tmp_path)
    monkeypatch.setattr(services, "LEDGER", tmp_path / "ledger.jsonl")
    monkeypatch.setattr(services, "CHAOS", tmp_path / "chaos.json")
    monkeypatch.setattr(services, "SHIP_SECONDS", 0)


@pytest.fixture
def ledger():
    return services.entries

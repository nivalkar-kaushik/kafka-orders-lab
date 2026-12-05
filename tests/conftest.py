import pytest

from app.config import get_settings


@pytest.fixture(autouse=True)
def no_slow_work(monkeypatch):
    monkeypatch.setenv("SLOW_WORK_SECONDS", "0")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()

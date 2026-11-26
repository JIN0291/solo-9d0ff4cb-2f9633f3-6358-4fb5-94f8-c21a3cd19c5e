"""MAX_CONCURRENT_ROUNDS 配置解析与应用装配测试。"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app.concurrency import SamplingRoundLimiter


def test_default_limit(monkeypatch):
    monkeypatch.delenv("MAX_CONCURRENT_ROUNDS", raising=False)
    assert main_mod._parse_max_rounds() == 4


@pytest.mark.parametrize("raw", ["0", "-1", "abc", "1.5", ""])
def test_invalid_limit_raises(monkeypatch, raw):
    monkeypatch.setenv("MAX_CONCURRENT_ROUNDS", raw)
    with pytest.raises(RuntimeError):
        main_mod._parse_max_rounds()


def test_lifespan_installs_limiter_from_env(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_ROUNDS", "2")
    with TestClient(main_mod.app) as client:
        limiter = client.app.state.round_limiter
        assert isinstance(limiter, SamplingRoundLimiter)
        assert limiter.max_rounds == 2
        # 信号量初始许可数等于配置上限
        assert limiter._semaphore._value == 2


def test_lifespan_limit_one(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_ROUNDS", "1")
    with TestClient(main_mod.app) as client:
        limiter = client.app.state.round_limiter
        assert limiter.max_rounds == 1
        assert limiter._semaphore._value == 1

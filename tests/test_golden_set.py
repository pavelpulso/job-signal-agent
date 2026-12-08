import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import main

GOLDEN_PATH = ROOT / "tests" / "golden" / "jobs.json"
CASES = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
SCORED_CASES = [c for c in CASES if "llm_response" in c]
LIVE_CASES = [c for c in SCORED_CASES if c["prefilter"] == "keep"]
IS_LIVE_ENABLED = os.getenv("GOLDEN_LIVE") == "1" and bool(os.getenv("GROQ_API_KEY") or os.getenv("GROQ_API_KEYS"))


def build_job(case):
    return dict(case["job"])


def run_prefilter(job):
    kept, _ = main.filter_geo_barcelona_or_remote([job])
    if not kept:
        return "drop_geo"
    kept, _ = main.filter_language_mismatches(kept)
    if not kept:
        return "drop_language"
    return "keep"


def serialize_llm_response(response):
    return response if isinstance(response, str) else json.dumps(response)


class FakeGroqResponse:
    status_code = 200
    headers = {}

    def __init__(self, content):
        self._content = content

    def raise_for_status(self):
        return None

    def json(self):
        return {"choices": [{"message": {"content": self._content}}]}


@pytest.fixture
def offline_scoring(monkeypatch, tmp_path):
    captured = []

    def fake_post(api_key, payload):
        captured.append(payload)
        return FakeGroqResponse(fake_post.content)

    monkeypatch.setattr(main, "GROQ_API_KEYS_LIST", ["test-key"])
    monkeypatch.setattr(main, "PROMPT_SNAPSHOTS_DIR", tmp_path / "snapshots")
    monkeypatch.setattr(main, "_groq_post_chat_completions", fake_post)
    fake_post.captured = captured
    return fake_post


def test_golden_set_size_and_coverage():
    assert len(CASES) >= 20
    assert len({c["id"] for c in CASES}) == len(CASES)
    assert {c["prefilter"] for c in CASES} == {"keep", "drop_geo", "drop_language"}
    assert any(c["expected_notify"] for c in SCORED_CASES)
    assert any(not c["expected_notify"] for c in SCORED_CASES)


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_prefilter_verdict(case):
    assert run_prefilter(build_job(case)) == case["prefilter"]


@pytest.mark.parametrize("case", SCORED_CASES, ids=lambda c: c["id"])
def test_scoring_with_recorded_response(case, offline_scoring):
    offline_scoring.content = serialize_llm_response(case["llm_response"])
    job = build_job(case)

    parsed, _ = main.score_job(job)

    low, high = case["expected_band"]
    assert low <= parsed["score"] <= high
    assert (parsed["score"] >= main.MIN_SCORE) == case["expected_notify"]
    assert isinstance(parsed["pros"], list) and isinstance(parsed["cons"], list)

    payload = offline_scoring.captured[0]
    assert payload["messages"][0]["content"] == main.SCORING_SYSTEM_PROMPT
    assert job["title"] in payload["messages"][1]["content"]
    assert payload["model"] == main.GROQ_MODEL


@pytest.mark.skipif(not IS_LIVE_ENABLED, reason="set GOLDEN_LIVE=1 and GROQ_API_KEY to run against the real model")
@pytest.mark.parametrize("case", LIVE_CASES, ids=lambda c: c["id"])
def test_live_scoring(case, monkeypatch, tmp_path):
    monkeypatch.setattr(main, "PROMPT_SNAPSHOTS_DIR", tmp_path / "snapshots")

    parsed, _ = main.score_job(build_job(case))

    low, high = case["expected_band"]
    assert low <= parsed["score"] <= high

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

os.environ["CANDIDATE_PROFILE_FILE"] = str(ROOT / "candidate_profile.example.txt")
os.environ["MATCHING_RULES_FILE"] = str(ROOT / "matching_rules.example.txt")
os.environ.pop("LEGACY_RU_SCORING", None)

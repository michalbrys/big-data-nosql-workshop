"""Puts ../starter on sys.path, so the reference solution uses the same helper modules as the students.

Every solution script and notebook starts with `import use_starter` before importing the helpers.
"""
import sys
from pathlib import Path

STARTER = Path(__file__).resolve().parents[1] / "starter"
if str(STARTER) not in sys.path:
    sys.path.insert(0, str(STARTER))

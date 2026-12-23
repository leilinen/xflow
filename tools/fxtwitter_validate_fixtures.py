#!/usr/bin/env python3
"""Validate that FxTwitter fixtures are valid JSON.

Kept as a lightweight sanity check for hand-authored fixture files; not part
of the Rust test suite.

Usage: python3 tools/fxtwitter_validate_fixtures.py [fixtures_dir]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REQUIRED_KEYS = {
    "profile.json": {"code", "user"},
    "timeline.json": {"code", "cursor", "results"},
    "status.json": {"code", "status", "thread"},
    "conversation.json": {"code", "status", "thread", "replies"},
    "error_user_not_found.json": {"code", "message"},
    "error_status_not_found.json": {"code", "status"},
}


def main() -> int:
    fixture_dir = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "fxtwitter"
    )
    failed = False
    for name, keys in sorted(REQUIRED_KEYS.items()):
        path = fixture_dir / name
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            print(f"MISSING {name}")
            failed = True
            continue
        except json.JSONDecodeError as error:
            print(f"INVALID JSON {name}: {error}")
            failed = True
            continue
        missing = keys - body.keys()
        if missing:
            print(f"MISSING KEYS {name}: {sorted(missing)}")
            failed = True
        else:
            print(f"OK {name}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

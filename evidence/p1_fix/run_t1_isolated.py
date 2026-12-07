"""Run the real T1 smoke against an isolated Pacer instance (port 6299).

`tests/t1_smoke.py` starts `PacerProc()` with the default PACER_PORT=6020 and
also sends its chat calls to `harness.PACER` (6020).  A Pacer instance is
already serving 6020 (production durability run) and must not be restarted or
disturbed, so this runner keeps the exact same test code path but binds the
test instance to a free port instead.  Nothing else is changed.
"""
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACER_DIR = HERE.parent.parent
sys.path.insert(0, str(PACER_DIR / "tests"))
os.environ["PACER_PORT"] = "6299"

import harness  # noqa: E402

harness.PACER = "http://127.0.0.1:6299"

import t1_smoke  # noqa: E402

raise SystemExit(t1_smoke.main())

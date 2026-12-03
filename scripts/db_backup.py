"""Operational CLI wrapper for StreamForge logical PostgreSQL backups (M6.3)."""

from __future__ import annotations

import sys

from streamforge.storage.backups import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

"""One-time script: create all SQLite tables."""
from __future__ import annotations

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.logging_config import configure_logging
from config.settings import settings
from db.session import init_db

if __name__ == "__main__":
    configure_logging()
    init_db()
    print(f"SQLite schema initialised at: {settings.sqlite_db_path}")

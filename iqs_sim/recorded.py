"""Optional: play back a real pull from a copy of the event database.

Needs `pip install -r requirements-db.txt` and resources/secrets/local_secrets.py
with DB_IP, DB_UNAME, DB_PWORD and DB_NAME. Nothing else in the simulator does.
"""
from __future__ import annotations

from typing import Any, List

from .models import Sample


def connect() -> Any:
    import mysql.connector
    from resources.secrets import local_secrets as s

    return mysql.connector.connect(
        host=s.DB_IP, user=s.DB_UNAME, password=s.DB_PWORD, database=s.DB_NAME)


def load_pull(db: Any, pull_id: str) -> List[Sample]:
    """The saved readings for a pull ID, or for any finished pull if "random"."""
    cursor = db.cursor(dictionary=True)
    if pull_id == "random":
        cursor.execute("SELECT pull_id FROM pulls WHERE final_distance IS NOT NULL "
                       "ORDER BY RAND() LIMIT 1")
        row = cursor.fetchone()
        if row is None:
            raise ValueError("the database has no finished pulls")
        pull_id = row["pull_id"]
        print(f"Playing back pull {pull_id}")
    cursor.execute("SELECT pull_time, distance, speed, chain_force FROM pull_data "
                   "WHERE pull_id = %s ORDER BY pull_time", (int(pull_id),))
    # Saved speeds are as decoded, so 10 times too low.
    return [(float(r["pull_time"]), float(r["distance"]), float(r["speed"]) * 10,
             float(r["chain_force"])) for r in cursor.fetchall()]

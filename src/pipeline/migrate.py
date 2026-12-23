import logging
import os
from pathlib import Path

import psycopg

from pipeline.config import load_settings

log = logging.getLogger("migrate")


def migrate(db, folder):
    with psycopg.connect(**db) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)")
        done = {row[0] for row in conn.execute("SELECT name FROM schema_migrations")}
        for path in sorted(Path(folder).glob("*.sql")):
            if path.name in done:
                continue
            conn.execute(path.read_text())
            conn.execute("INSERT INTO schema_migrations VALUES (%s)", (path.name,))
            log.info("applied %s", path.name)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    migrate(load_settings().db, os.getenv("MIGRATIONS_DIR", "migrations"))


if __name__ == "__main__":
    main()

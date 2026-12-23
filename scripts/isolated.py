import os
import time

import psycopg

from pipeline.config import load_settings
from pipeline.migrate import migrate


def isolated_settings(name, topic=None):
    schema = f"{name}_{int(time.time() * 1000)}"
    os.environ["POSTGRES_SCHEMA"] = schema
    os.environ["KAFKA_GROUP_ID"] = schema
    os.environ["KAFKA_TOPIC"] = topic or schema
    settings = load_settings()
    with psycopg.connect(**settings.db, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
    migrate(settings.db, os.getenv("MIGRATIONS_DIR", "migrations"))
    return settings


def drop_schema(settings):
    schema = settings.group_id
    with psycopg.connect(**settings.db, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {schema} CASCADE")

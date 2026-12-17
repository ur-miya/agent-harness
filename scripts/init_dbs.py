import psycopg

ADMIN_DSN = "postgresql://temporal:temporal-local-only@localhost:5432/postgres"

with psycopg.connect(ADMIN_DSN, autocommit=True) as conn:
    for name in ("publisher", "harness"):
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if exists:
            print(f"database '{name}' already exists")
        else:
            conn.execute(f'CREATE DATABASE "{name}"')
            print(f"database '{name}' created")
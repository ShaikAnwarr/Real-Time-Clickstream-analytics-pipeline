# create_tables.py
import os
from sqlalchemy import create_engine, text
import urllib.parse
from pathlib import Path

# DB env / defaults (same as other scripts)
PG_HOST = os.environ.get("POSTGRES_HOST", "localhost")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB   = os.environ.get("POSTGRES_DB", "clickstream")
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")

def pg_engine():
    pw = urllib.parse.quote_plus(PG_PASS)
    url = f"postgresql://{PG_USER}:{pw}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url, connect_args={})

def load_sql_file(path: Path) -> str:
    text_parts = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            # skip SQL single-line comments
            stripped = line.rstrip("\n")
            if stripped.strip().startswith("--"):
                continue
            text_parts.append(stripped)
    # join lines back; keep semicolons so we can split statements
    return "\n".join(text_parts)

def main():
    sql_path = Path("sql") / "create_tables.sql"
    if not sql_path.exists():
        raise SystemExit(f"SQL file not found: {sql_path.resolve()}")

    engine = pg_engine()
    sql_text = load_sql_file(sql_path)

    # split on semicolons; remove leftover whitespace; ignore tiny fragments
    raw_stmts = [s.strip() for s in sql_text.split(";")]
    stmts = [s for s in raw_stmts if s and len(s) > 3]  # ignore very short fragments

    if not stmts:
        print("No SQL statements found after parsing. Please check create_tables.sql")
        return

    print(f"Found {len(stmts)} statements to run:")
    for i, s in enumerate(stmts, 1):
        preview = s.replace("\n", " ")[:240]
        print(f"--- stmt {i} preview: {preview!s} ...")

    # execute statements inside a transaction
    with engine.begin() as conn:
        for i, stmt in enumerate(stmts, 1):
            print(f"Executing statement {i}/{len(stmts)}...")
            conn.execute(text(stmt))
    print("✅ Tables created successfully.")

if __name__ == "__main__":
    main()

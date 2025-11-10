from sqlalchemy import create_engine, text

engine = create_engine("postgresql://postgres:postgres@localhost:5432/clickstream")

with engine.connect() as conn:
    print("Tables in public schema:")
    for row in conn.execute(text("SELECT table_name FROM information_schema.tables WHERE table_schema='public'")).fetchall():
        print(" ", row[0])
    for tbl in ("active_users","top_products","conversion_rates"):
        try:
            cnt = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
            print(f"{tbl}: {cnt} rows")
            rows = conn.execute(text(f"SELECT * FROM {tbl} ORDER BY 1 DESC LIMIT 5")).fetchall()
            print("  sample:", rows)
        except Exception as e:
            print(f"{tbl}: error -> {e}")

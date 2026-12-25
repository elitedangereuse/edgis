import os
import gzip
import json

from dotenv import load_dotenv

# NOTE: psycopg2, execute_values, ijson and tqdm are imported lazily inside the
# functions that use them (the nightly dump path). Keeping them out of module
# import means lightweight consumers -- e.g. the single-system admin refresh in
# spansh_system_refresh.py, which runs on a psycopg (v3) connection -- can import
# the shared upsert fragments below without requiring psycopg2 in their venv.

load_dotenv()

DB_HOST = os.getenv("DB_HOST")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
BATCH_SIZE = 5000  # Larger batch size for fewer commits

# Shared upsert semantics for systems_big. Both the nightly batch path
# (insert_batch) and the single-system refresh build their INSERT from these,
# so the ON CONFLICT merge rules stay in parity. mainstar is COALESCE'd (the
# /system API cannot supply it; a later dump fills it); name/coords/updatetime
# always take the freshest Spansh value.
SYSTEMS_COLUMNS = "(id64, name, mainstar, coords, updatetime)"
SYSTEMS_UPSERT_SET = """
    ON CONFLICT (id64) DO UPDATE
    SET mainstar = COALESCE(EXCLUDED.mainstar, systems_big.mainstar),
        name = EXCLUDED.name,
        coords = EXCLUDED.coords,
        updatetime = EXCLUDED.updatetime
"""

# Single-row upsert (plain cursor.execute, driver-agnostic: works on both
# psycopg2 and psycopg v3 cursors). Coords come as x/y/z scalars.
UPSERT_SYSTEM = (
    f"INSERT INTO systems_big {SYSTEMS_COLUMNS}\n"
    "    VALUES (%s, %s, %s, ST_SetSRID(ST_MakePoint(%s, %s, %s), 0), %s)"
    f"{SYSTEMS_UPSERT_SET};"
)


def upsert_system(cursor, id64, name, mainstar, x, y, z, updatetime):
    """Upsert one systems_big row. Caller owns the transaction (commit)."""
    cursor.execute(
        UPSERT_SYSTEM, (id64, name, mainstar, x, y, z, updatetime)
    )


def import_systems(file_path):
    import ijson
    import psycopg2
    from tqdm import tqdm

    conn = psycopg2.connect(
        dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, host=DB_HOST
    )
    cursor = conn.cursor()

    is_gz = file_path.endswith(".gz")
    opener = gzip.open if is_gz else open

    total_bytes = os.path.getsize(file_path)
    batch = []

    with opener(file_path, "rb") as file, tqdm(
        unit="systems", desc="Ingesting systems"
    ) as pbar:
        for system in ijson.items(file, "item"):
            id64 = system.get("id64")
            name = system.get("name")
            main_star = system.get("mainStar")
            coords = system.get("coords", {})
            update_time = system.get("updateTime")

            if not coords:
                continue

            pointz = f"POINTZ({coords.get('x', 0)} {coords.get('y', 0)} {coords.get('z', 0)})"
            batch.append((id64, name, main_star, pointz, update_time))

            if len(batch) >= BATCH_SIZE:
                insert_batch(cursor, batch)
                conn.commit()
                batch.clear()
            pbar.update(1)

        if batch:
            insert_batch(cursor, batch)
            conn.commit()

    cursor.close()
    conn.close()


def insert_batch(cursor, batch):
    from psycopg2.extras import execute_values

    query = (
        f"INSERT INTO systems_big {SYSTEMS_COLUMNS}\n"
        "    VALUES %s"
        f"{SYSTEMS_UPSERT_SET};"
    )
    try:
        execute_values(
            cursor,
            query,
            batch,
            template="(%s, %s, %s, ST_SetSRID(ST_GeomFromText(%s), 0), %s)",
        )
    except Exception as e:
        print(f"Error inserting batch: {e}")


if __name__ == "__main__":
    import_systems("systems.json.gz")

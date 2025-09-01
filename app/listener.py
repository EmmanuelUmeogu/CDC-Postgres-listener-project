import json, os, time, signal, sys
import psycopg2
import psycopg2.extras
import yaml
import time
import psycopg2
from datetime import datetime, timezone
from fastavro import parse_schema, writer


STOP = False

def handle_sig(sig, frame):
    global STOP
    STOP = True

signal.signal(signal.SIGINT, handle_sig)
signal.signal(signal.SIGTERM, handle_sig)

def load_config():
    cfg_path = os.environ.get("APP_CONFIG", "/app/config.yaml")
    with open(cfg_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def connect_db(cfg, retries=10, delay=3):
    """Try to connect to Postgres with retries."""
    for attempt in range(1, retries + 1):
        try:
            return psycopg2.connect(
                host=cfg["db"]["host"],
                port=cfg["db"]["port"],
                user=cfg["db"]["user"],
                password=cfg["db"]["password"],
                dbname=cfg["db"]["database"],
            )
        except psycopg2.OperationalError as e:
            print(f"[listener] DB connection failed (attempt {attempt}/{retries}): {e}")
            if attempt == retries:
                raise
            time.sleep(delay)


def load_offset(path):
    if not os.path.exists(path):
        return 0
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return int(data.get("last_event_id", 0))
    except Exception:
        return 0

def save_offset(path, last_id):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"last_event_id": last_id}, f)
    os.replace(tmp, path)

def to_ms(ts):
    # ts is aware timestamptz from DB cursor if using DictCursor, else string;
    # be robust to both:
    if isinstance(ts, datetime):
        return int(ts.timestamp() * 1000)
    # fallback parse
    return int(datetime.fromisoformat(str(ts).replace("Z","+00:00")).timestamp() * 1000)

def build_event(row, schema_version):
    # row: dict from cdc_events
    key_id = row["pk"].get("id")
    before_json = json.dumps(row["before"]) if row["before"] is not None else None
    after_json  = json.dumps(row["after"])  if row["after"]  is not None else None
    ts_ms = to_ms(row["ts"])
    return {
        "key": {"id": int(key_id) if key_id is not None else -1},
        "op": row["op"],
        "ts_ms": ts_ms,
        "before_json": before_json,
        "after_json": after_json,
        "schema_version": schema_version
    }

def avro_write_single(avro_schema, out_dir, table, evt_id, record):
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"public.{table}.event-{evt_id}.avro")
    with open(path, "wb") as f:
        writer(f, avro_schema, [record])
    return path

def main():
    cfg = load_config()

    offsets_path = cfg["offsets"]["path"]
    last_id = load_offset(offsets_path)

    include_tables = set(cfg["filters"]["include"])
    avro_dir = cfg["artifacts"]["avro_dir"]

    # Load Avro schema for users
    with open(cfg["schemas"]["users"]["path"], "r", encoding="utf-8") as f:
        users_schema = parse_schema(json.load(f))
    users_version = cfg["schemas"]["users"]["version"]

    conn = connect_db(cfg)
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    print(f"[listener] Starting from offset id > {last_id}")
    interval = cfg["polling"]["interval_ms"] / 1000.0

    try:
        while not STOP:
            # fetch in small batches to ensure resumability & avoid duplicates
            cur.execute("""
                SELECT id, schema_name, table_name, op, pk, before, after, ts
                FROM public.cdc_events
                WHERE id > %s
                ORDER BY id ASC
                LIMIT 100;
            """, (last_id,))
            rows = cur.fetchall()

            if not rows:
                time.sleep(interval)
                continue

            for row in rows:
                tbl = f'{row["schema_name"]}.{row["table_name"]}'
                if tbl not in include_tables:
                    last_id = row["id"]
                    save_offset(offsets_path, last_id)
                    continue

                # Build event & select schema by table
                if tbl == "public.users":
                    record = build_event(row, f'users_{users_version}')
                    out_path = avro_write_single(users_schema, avro_dir, "users", row["id"], record)
                    print(f"[listener] wrote {out_path}")
                else:
                    # Not configured; skip but still advance offset
                    print(f"[listener] skip table {tbl}")
                last_id = row["id"]
                save_offset(offsets_path, last_id)

    finally:
        cur.close()
        conn.close()
        print("[listener] Stopped.")

if __name__ == "__main__":
    main()

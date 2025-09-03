import json
import os
import sys
import base64
import re
import traceback
from typing import Dict, Any, Optional

import boto3
import psycopg2
from psycopg2 import sql
from psycopg2 import extras
from psycopg2.errors import UndefinedObject

# --- Env/config ---
PG_DSN        = os.getenv("PG_DSN") or os.getenv("DB_DSN")
REPL_PLUGIN   = os.getenv("REPL_PLUGIN", "pgoutput")        # "pgoutput" (Aurora) or "wal2json"
SLOT          = os.getenv("SLOT", "poc_slot")
PUBLICATION   = os.getenv("PUBLICATION", "cdc_pub")
TOPIC_ARN     = os.getenv("TOPIC_ARN")
AWS_REGION    = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")

WAL2JSON_OPTS = os.getenv("WAL2JSON_OPTS", "")              # e.g. 'pretty-print=1,format-version=2'
PGOUTPUT_PROTO_VERSION = os.getenv("PGOUTPUT_PROTO_VERSION", "1")
PGOUTPUT_PUBLICATIONS  = os.getenv("PGOUTPUT_PUBLICATIONS", PUBLICATION)

DEFAULT_MESSAGE_GROUP  = os.getenv("MESSAGE_GROUP_ID", "cdc-default")
DEDUPE_FROM_LSN        = os.getenv("DEDUPE_FROM_LSN", "1") == "1"

sns = boto3.client("sns", region_name=AWS_REGION)


# ---------------------------
# Helpers & setup
# ---------------------------

def parse_kv_opts(s: str) -> Dict[str, str]:
    d: Dict[str, str] = {}
    if not s or not s.strip():
        return d
    for part in s.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" in part:
            k, v = part.split("=", 1)
            d[k.strip()] = v.strip()
        else:
            d[part] = "1"
    return d


def ensure_publication(conn) -> None:
    with conn.cursor() as cur:
        try:
            cur.execute(sql.SQL("CREATE PUBLICATION {} FOR ALL TABLES").format(sql.Identifier(PUBLICATION)))
            print(f"[setup] Created publication {PUBLICATION}")
        except Exception as e:
            if "already exists" in str(e).lower():
                print(f"[setup] Publication {PUBLICATION} already exists")
            else:
                raise


def try_create_slot(conn, slot: str, plugin: str) -> None:
    with conn.cursor() as cur:
        try:
            cur.execute("SELECT * FROM pg_create_logical_replication_slot(%s, %s);", (slot, plugin))
            print(f"[setup] Created replication slot '{slot}' with plugin '{plugin}'")
        except Exception as e:
            conn.rollback()
            msg = str(e).lower()
            if "already exists" in msg:
                print(f"[setup] Slot '{slot}' already exists ({plugin})")
                return
            if plugin == "wal2json" and ("not installed" in msg or "0a000" in msg):
                print("[fatal] wal2json not available on this server (Aurora typically). Use pgoutput or RDS PG.")
                sys.exit(2)
            print(f"[setup] create slot error: {e}")
            raise


def ensure_slot_and_pub():
    if not PG_DSN:
        print("[fatal] PG_DSN/DB_DSN env is required")
        sys.exit(1)
    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    try:
        if REPL_PLUGIN == "pgoutput":
            ensure_publication(conn)
            try:
                try_create_slot(conn, SLOT, "pgoutput")
            except UndefinedObject:
                pass
        elif REPL_PLUGIN == "wal2json":
            try_create_slot(conn, SLOT, "wal2json")
        else:
            print(f"[fatal] Unknown REPL_PLUGIN '{REPL_PLUGIN}'")
            sys.exit(1)
    finally:
        conn.close()


def compute_dedupe_id(lsn: Optional[str], xid: Optional[int]) -> Optional[str]:
    if not DEDUPE_FROM_LSN:
        return None
    if lsn:
        return f"lsn:{lsn}"
    if xid:
        return f"xid:{xid}"
    return None


def publish_to_sns(message: Dict[str, Any], group_id: str, dedupe_id: Optional[str]) -> None:
    kwargs = {
        "TopicArn": TOPIC_ARN,
        "Message": json.dumps(message, separators=(",", ":"), default=str),
        "MessageGroupId": group_id,
    }
    if dedupe_id:
        kwargs["MessageDeduplicationId"] = dedupe_id
    sns.publish(**kwargs)


def extract_row_json_from_pgoutput_frame(payload_b64: str) -> Optional[Dict[str, Any]]:
    """
    Decode a pgoutput frame (base64) and extract the embedded row-level JSON.
    Your INSERT frames include a JSON object for the row; we pull that out safely.
    Returns a dict or None if not found / not applicable (e.g., B/R/C frames).
    """
    if not payload_b64:
        return None
    try:
        raw = base64.b64decode(payload_b64)
    except Exception:
        return None

    # Keep only printable chars (tab, newline, CR, and ASCII 0x20..0x7E)
    cleaned = bytes(c for c in raw if c in (9, 10, 13) or 32 <= c <= 126).decode("utf-8", errors="ignore")

    # Find the largest {...} block (row JSON is the largest text block)
    matches = list(re.finditer(r'\{.*\}', cleaned))
    if not matches:
        return None

    json_str = max((m.group(0) for m in matches), key=len)
    try:
        return json.loads(json_str)
    except Exception:
        return None


# ---------------------------
# Streaming
# ---------------------------

def stream_pgoutput():
    """
    pgoutput is binary. We:
      - receive raw frames (decode=False),
      - try to extract row JSON (INSERT frames),
      - publish the row JSON to SNS,
      - set MessageGroupId = customer_id (exact UUID) when present.
    """
    options = {
        "proto_version": PGOUTPUT_PROTO_VERSION,
        "publication_names": PGOUTPUT_PUBLICATIONS,
    }
    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    cur = conn.cursor()

    print(f"[stream] Starting pgoutput on slot='{SLOT}', publications='{PGOUTPUT_PUBLICATIONS}'")

    def on_message(msg):
        lsn = str(getattr(msg, "data_start", ""))

        # Raw payload (bytes)
        payload = getattr(msg, "payload", b"")
        if isinstance(payload, (bytes, bytearray)):
            payload_b64 = base64.b64encode(payload).decode("ascii")
        elif isinstance(payload, str):
            # very rare; normalize to b64
            payload_b64 = base64.b64encode(payload.encode("utf-8", "ignore")).decode("ascii")
        else:
            payload_b64 = ""

        row = extract_row_json_from_pgoutput_frame(payload_b64)

        if row:
            # EXACTLY the customer_id as MessageGroupId if present
            group_id = row.get("customer_id") or row.get("account_id") or row.get("user_id") or row.get("tenant_id") or DEFAULT_MESSAGE_GROUP
            dedupe_id = compute_dedupe_id(lsn, None)

            # Publish JUST the row JSON (clean payload for consumers)
            publish_to_sns(row, group_id, dedupe_id)
        else:
            # Skip non-row frames (Begin/Relation/Commit, etc.)
            pass

        # ACK via cursor
        cur.send_feedback(flush_lsn=getattr(msg, "data_start", None))

    try:
        cur.start_replication(slot_name=SLOT, options=options, decode=False)
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


def stream_wal2json():
    """
    wal2json emits JSON text already. (Not for Aurora; kept for completeness.)
    """
    options = parse_kv_opts(WAL2JSON_OPTS)
    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    cur = conn.cursor()

    print(f"[stream] Starting wal2json on slot='{SLOT}', opts={options or '{}'}")

    def on_message(msg):
        raw = getattr(msg, "payload", b"")
        text = raw.decode("utf-8", "ignore") if isinstance(raw, (bytes, bytearray)) else str(raw)
        try:
            obj = json.loads(text)
        except Exception:
            obj = {"raw": text}

        # Derive group id from first change if possible
        group_id = DEFAULT_MESSAGE_GROUP
        xid = obj.get("xid")
        try:
            changes = obj.get("change") or []
            if changes:
                first = changes[0]
                names = first.get("columnnames") or []
                vals  = first.get("columnvalues") or []
                row = {names[i]: vals[i] for i in range(min(len(names), len(vals)))}
                group_id = (row.get("customer_id") or row.get("account_id")
                            or row.get("user_id") or row.get("tenant_id")
                            or DEFAULT_MESSAGE_GROUP)
        except Exception:
            pass

        dedupe_id = compute_dedupe_id(None, xid)
        publish_to_sns(obj, group_id, dedupe_id)

        # ACK
        cur.send_feedback(flush_lsn=getattr(msg, "data_start", None))

    try:
        cur.start_replication(slot_name=SLOT, options=options, decode=True)
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


def main():
    if not TOPIC_ARN:
        print("[fatal] TOPIC_ARN env is required")
        sys.exit(1)
    if not PG_DSN:
        print("[fatal] PG_DSN/DB_DSN env is required")
        sys.exit(1)

    print(f"[boot] plugin={REPL_PLUGIN} slot={SLOT} topic={TOPIC_ARN}")

    try:
        ensure_slot_and_pub()
    except SystemExit:
        raise
    except Exception as e:
        print(f"[setup] Unexpected error:\n{e}\n{traceback.format_exc()}")
        sys.exit(1)

    try:
        if REPL_PLUGIN == "pgoutput":
            stream_pgoutput()
        elif REPL_PLUGIN == "wal2json":
            stream_wal2json()
        else:
            print(f"[fatal] Unknown REPL_PLUGIN '{REPL_PLUGIN}'")
            sys.exit(1)
    except SystemExit:
        raise
    except Exception as e:
        print(f"[stream] Unexpected error:\n{e}\n{traceback.format_exc()}")
        sys.exit(1)


if __name__ == "__main__":
    main()

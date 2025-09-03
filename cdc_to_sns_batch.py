import json
import os
import sys
import base64
import hashlib
import traceback
from typing import Dict, Any, Optional, List

import boto3
import psycopg2
from psycopg2 import sql
from psycopg2 import extras
from psycopg2.errors import UndefinedObject

# --- Env/config ---
PG_DSN        = os.getenv("PG_DSN") or os.getenv("DB_DSN")
REPL_PLUGIN   = os.getenv("REPL_PLUGIN", "wal2json")        # "pgoutput" (Aurora) or "wal2json"
SLOT          = os.getenv("SLOT", "poc_slot")
PUBLICATION   = os.getenv("PUBLICATION", "cdc_pub")
TOPIC_ARN     = os.getenv("TOPIC_ARN")
AWS_REGION    = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")

# Default opts ensure keys/ids are present; remove add-tables if you want all tables
WAL2JSON_OPTS = os.getenv(
    "WAL2JSON_OPTS",
    "pretty-print=0,format-version=2,include-xids=1,include-timestamp=1,include-pk=1,include-lsn=1"
)
PGOUTPUT_PROTO_VERSION = os.getenv("PGOUTPUT_PROTO_VERSION", "1")
PGOUTPUT_PUBLICATIONS  = os.getenv("PGOUTPUT_PUBLICATIONS", PUBLICATION)

DEFAULT_MESSAGE_GROUP  = os.getenv("MESSAGE_GROUP_ID", "cdc-default")
DEDUPE_FROM_LSN        = os.getenv("DEDUPE_FROM_LSN", "1") == "1"

sns = boto3.client("sns", region_name=AWS_REGION)

# ---------------- helpers ----------------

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
    """Only for pgoutput."""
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
            if plugin == "wal2json" and (
                "not installed" in msg
                or "0a000" in msg
                or ("logical decoding plugin" in msg and "not found" in msg)
            ):
                print("[fatal] wal2json not available on this server build. Use pgoutput (or another engine/version).")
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
    """
    Preferred: LSN (stable and monotonic per stream).
    Fallback: XID.
    """
    if not DEDUPE_FROM_LSN:
        return None
    if lsn:
        return f"lsn:{lsn}"
    if xid:
        return f"xid:{xid}"
    return None


def extract_customer_id_from_change(change: Dict[str, Any]) -> Optional[str]:
    """
    Try to extract 'customer_id' from a single wal2json change entry.
    Looks in columnnames/columnvalues and oldkeys.keynames/keyvalues.
    """
    # INSERT/UPDATE new values
    names: List[str] = change.get("columnnames") or []
    vals:  List[Any] = change.get("columnvalues") or []
    if names and vals and "customer_id" in names:
        try:
            idx = names.index("customer_id")
            v = vals[idx]
            if v is not None and str(v):
                return str(v).strip()
        except Exception:
            pass

    # UPDATE/DELETE old keys (requires include-pk=1 or REPLICA IDENTITY FULL)
    oldkeys = change.get("oldkeys") or {}
    keynames: List[str] = oldkeys.get("keynames") or []
    keyvals:  List[Any] = oldkeys.get("keyvalues") or []
    if keynames and keyvals and "customer_id" in keynames:
        try:
            idx = keynames.index("customer_id")
            v = keyvals[idx]
            if v is not None and str(v):
                return str(v).strip()
        except Exception:
            pass

    return None


def extract_customer_id_from_obj(obj: Dict[str, Any]) -> Optional[str]:
    changes = obj.get("change") or []
    for ch in changes:
        cid = extract_customer_id_from_change(ch)
        if cid:
            return cid
    return None


def publish_to_sns(message: Dict[str, Any], group_id: Optional[str], dedupe_id: Optional[str]) -> None:
    """
    For FIFO topics:
      - Always send MessageGroupId (prefer the exact customer_id string).
      - Always provide MessageDeduplicationId (either LSN/XID-based or a content hash fallback).
    For standard topics:
      - Send just Message.
    """
    is_fifo = bool(TOPIC_ARN and TOPIC_ARN.endswith(".fifo"))
    body = json.dumps(message, separators=(",", ":"), default=str)

    kwargs = {"TopicArn": TOPIC_ARN, "Message": body}

    if is_fifo:
        group = group_id if (group_id and str(group_id)) else DEFAULT_MESSAGE_GROUP
        kwargs["MessageGroupId"] = str(group)

        if not dedupe_id:
            dedupe_id = "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest()
        kwargs["MessageDeduplicationId"] = dedupe_id

    sns.publish(**kwargs)

# ---------------- streaming ----------------

def stream_pgoutput():
    """pgoutput is a binary protocol: use decode=False and forward base64 payload."""
    options = {
        "proto_version": PGOUTPUT_PROTO_VERSION,
        "publication_names": PGOUTPUT_PUBLICATIONS,
    }
    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    cur = conn.cursor()

    print(f"[stream] Starting pgoutput on slot='{SLOT}', publications='{PGOUTPUT_PUBLICATIONS}'")

    def on_message(msg):  # no type hint
        raw = getattr(msg, "payload", b"")
        raw_bytes = raw.encode("utf-8", "ignore") if isinstance(raw, str) else (raw or b"")

        envelope = {
            "plugin": "pgoutput",
            "data_start": str(getattr(msg, "data_start", "")),
            "wal_end": str(getattr(msg, "wal_end", "")),
            "time": str(getattr(msg, "timestamp", "")),
            "payload_b64": base64.b64encode(raw_bytes).decode("ascii"),
        }

        group_id = DEFAULT_MESSAGE_GROUP  # cannot parse pgoutput here
        dedupe_id = compute_dedupe_id(str(getattr(msg, "data_start", "")), None)

        publish_to_sns(envelope, group_id, dedupe_id)
        cur.send_feedback(flush_lsn=getattr(msg, "data_start", None))

    try:
        cur.start_replication(slot_name=SLOT, options=options, decode=False)
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


def stream_wal2json():
    """wal2json emits JSON text: use decode=True and parse."""
    options = parse_kv_opts(WAL2JSON_OPTS)
    if not options:
        options = {
            "format-version": "2",
            "include-xids": "1",
            "include-timestamp": "1",
            "include-pk": "1",
            "include-lsn": "1",
        }

    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    cur = conn.cursor()

    print(f"[stream] Starting wal2json on slot='{SLOT}', opts={options or '{}'}")

    def on_message(msg):  # no type hint
        raw = getattr(msg, "payload", b"")
        text = raw.decode("utf-8", "ignore") if isinstance(raw, (bytes, bytearray)) else str(raw)
        try:
            obj = json.loads(text)
        except Exception:
            obj = {"raw": text}

        # Preferred dedupe from the streaming frame; fallback to value in payload
        lsn_from_stream = str(getattr(msg, "data_start", "")) or obj.get("lsn")
        xid = obj.get("xid")

        # Group: EXACT customer_id if present; otherwise default
        customer_id = extract_customer_id_from_obj(obj)
        group_id = customer_id if customer_id else DEFAULT_MESSAGE_GROUP

        # tiny debug so you can confirm grouping choice
        if customer_id:
            print(f"[group] customer_id={customer_id}")
        else:
            print("[group] customer_id not found, using default group")

        dedupe_id = compute_dedupe_id(lsn_from_stream, xid)
        publish_to_sns(obj, group_id, dedupe_id)

        # ACK
        cur.send_feedback(flush_lsn=getattr(msg, "data_start", None))

    try:
        cur.start_replication(slot_name=SLOT, options=options, decode=True)
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


# ---------------- main ----------------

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

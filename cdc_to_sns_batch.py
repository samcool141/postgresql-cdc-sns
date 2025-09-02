import json
import os
import sys
import time
import traceback
from typing import Dict, Any, Optional

import boto3
import psycopg2
from psycopg2 import sql
from psycopg2 import extras
from psycopg2.errors import UndefinedObject

# --- Env/config ---
PG_DSN        = os.getenv("PG_DSN") or os.getenv("DB_DSN")  # "host=... dbname=... user=... password=... port=5432"
REPL_PLUGIN   = os.getenv("REPL_PLUGIN", "pgoutput")        # "pgoutput" (Aurora) or "wal2json" (RDS/self-hosted)
SLOT          = os.getenv("SLOT", "poc_slot")
PUBLICATION   = os.getenv("PUBLICATION", "cdc_pub")         # used for pgoutput
TOPIC_ARN     = os.getenv("TOPIC_ARN")
AWS_REGION    = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")

# wal2json options (stringified JSON or simple "k=v,k=v")
WAL2JSON_OPTS = os.getenv("WAL2JSON_OPTS", "")              # ex: 'pretty-print=1,format-version=2'
# pgoutput options
PGOUTPUT_PROTO_VERSION = os.getenv("PGOUTPUT_PROTO_VERSION", "1")
PGOUTPUT_PUBLICATIONS  = os.getenv("PGOUTPUT_PUBLICATIONS", PUBLICATION)

# FIFO SNS controls
DEFAULT_MESSAGE_GROUP  = os.getenv("MESSAGE_GROUP_ID", "cdc-default")  # fallback if no entity key
DEDUPE_FROM_LSN        = os.getenv("DEDUPE_FROM_LSN", "1") == "1"      # use LSN/xid as dedupe id when possible

sns = boto3.client("sns", region_name=AWS_REGION)


def parse_kv_opts(s: str) -> Dict[str, str]:
    """
    Parse a simple "k=v,k=v" string into dict. Empty string -> {}.
    """
    if not s.strip():
        return {}
    out = {}
    for part in s.split(","):
        if not part.strip():
            continue
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
        else:
            out[part.strip()] = "1"
    return out


def ensure_publication(conn) -> None:
    """
    Ensure a publication exists for pgoutput (idempotent).
    """
    with conn.cursor() as cur:
        try:
            cur.execute(
                sql.SQL("CREATE PUBLICATION {} FOR ALL TABLES").format(sql.Identifier(PUBLICATION))
            )
            print(f"[setup] Created publication {PUBLICATION}")
        except Exception as e:
            # If already exists, ignore; else re-raise
            msg = str(e).lower()
            if "already exists" in msg:
                print(f"[setup] Publication {PUBLICATION} already exists")
            else:
                raise


def try_create_slot(conn, slot: str, plugin: str) -> None:
    """
    Try to create a logical replication slot. If it already exists, ignore.
    If wal2json isn't available, exit 2 (clean fail-fast).
    """
    with conn.cursor() as cur:
        try:
            cur.execute("SELECT * FROM pg_create_logical_replication_slot(%s, %s);", (slot, plugin))
            print(f"[setup] Created replication slot '{slot}' with plugin '{plugin}'")
        except Exception as e:
            # Clear failed state for subsequent commands
            conn.rollback()
            msg = str(e)
            low = msg.lower()
            if "already exists" in low:
                print(f"[setup] Slot '{slot}' already exists ({plugin})")
                return
            if plugin == "wal2json" and ("not installed" in low or "0a000" in low):
                print("[fatal] wal2json not available on this server (Aurora typically). "
                      "Use pgoutput or switch source to RDS PostgreSQL.")
                sys.exit(2)
            # Some UIs mask pg_lsn issues; still surface the root cause here.
            print(f"[setup] create slot error: {msg}")
            raise


def ensure_slot_and_pub():
    """
    One-off setup connection in autocommit, never reused for streaming.
    """
    if not PG_DSN:
        print("[fatal] PG_DSN/DB_DSN env is required")
        sys.exit(1)

    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    try:
        if REPL_PLUGIN == "pgoutput":
            # Ensure publication exists (idempotent)
            ensure_publication(conn)
            # Optional: explicitly create a named slot with pgoutput if your code expects it
            try:
                try_create_slot(conn, SLOT, "pgoutput")
            except UndefinedObject:
                # Older engines might not like explicit create; safe to continue because pgoutput can stream
                pass
        elif REPL_PLUGIN == "wal2json":
            # Will fail on Aurora; succeed on RDS/self-hosted PG with wal2json extension installed
            try_create_slot(conn, SLOT, "wal2json")
        else:
            print(f"[fatal] Unknown REPL_PLUGIN '{REPL_PLUGIN}'. Use 'pgoutput' or 'wal2json'.")
            sys.exit(1)
    finally:
        conn.close()


def compute_group_id(payload: Dict[str, Any]) -> str:
    """
    Heuristic: prefer customer_id/account_id if present, else fallback.
    """
    for k in ("customer_id", "account_id", "user_id", "tenant_id"):
        v = payload.get(k)
        if isinstance(v, str) and v:
            return f"{k}:{v}"
    return DEFAULT_MESSAGE_GROUP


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


def stream_pgoutput():
    """
    Start logical replication with pgoutput. Requires a publication.
    """
    options = {
        "proto_version": PGOUTPUT_PROTO_VERSION,
        "publication_names": PGOUTPUT_PUBLICATIONS,
    }

    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    conn.autocommit = True
    cur = conn.cursor()

    print(f"[stream] Starting pgoutput on slot='{SLOT}', publications='{PGOUTPUT_PUBLICATIONS}'")

    def on_message(msg: extras.LogicalReplicationMessage):
        # msg.payload is a decoded structure when decode=True is used; with psycopg2 it is often bytes -> we parse below.
        # In psycopg2 pgoutput, payload is bytes; you’d need a decoder to map to rows. For simplicity, wrap metadata.
        payload_text = getattr(msg, "payload", None)
        # Build a generic envelope with metadata + raw payload bytes (base64/str)
        envelope = {
            "plugin": "pgoutput",
            "data_start": str(msg.data_start),
            "wal_end": str(getattr(msg, "wal_end", "")),
            "time": getattr(msg, "timestamp", None),
            "payload": payload_text.decode("utf-8", errors="ignore") if isinstance(payload_text, (bytes, bytearray)) else payload_text,
        }

        # Best effort group/dedupe
        group_id = compute_group_id({})
        dedupe_id = compute_dedupe_id(str(msg.data_start), None)

        publish_to_sns(envelope, group_id, dedupe_id)
        # Acknowledge up to this LSN
        msg.send_feedback(flush_lsn=msg.data_start)

    try:
        cur.start_replication(
            slot_name=SLOT,
            options=options,
            decode=True
        )
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


def stream_wal2json():
    """
    Start logical replication with wal2json (not available on Aurora).
    """
    options = parse_kv_opts(WAL2JSON_OPTS)

    conn = psycopg2.connect(PG_DSN, connection_factory=extras.LogicalReplicationConnection)
    conn.autocommit = True
    cur = conn.cursor()

    print(f"[stream] Starting wal2json on slot='{SLOT}', opts={options or '{}'}")

    def on_message(msg: extras.LogicalReplicationMessage):
        raw = msg.payload
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        try:
            obj = json.loads(text)
        except Exception:
            # If wal2json not actually emitting JSON (or error), send raw
            obj = {"raw": text}

        # Heuristic: derive group id from first change if available
        group_id = DEFAULT_MESSAGE_GROUP
        xid = obj.get("xid")

        try:
            changes = obj.get("change") or []
            if changes:
                first = changes[0]
                # Try to extract a customer_id from columns
                names = first.get("columnnames") or []
                vals  = first.get("columnvalues") or []
                row = {names[i]: vals[i] for i in range(min(len(names), len(vals)))}
                group_id = compute_group_id(row)
        except Exception:
            pass

        dedupe_id = compute_dedupe_id(None, xid)
        publish_to_sns(obj, group_id, dedupe_id)

        # Ack this LSN
        msg.send_feedback(flush_lsn=msg.data_start)

    try:
        cur.start_replication(
            slot_name=SLOT,
            options=options,
            decode=True
        )
        cur.consume_stream(on_message)
    finally:
        cur.close()
        conn.close()


def main():
    # Guard rails
    if not TOPIC_ARN:
        print("[fatal] TOPIC_ARN env is required")
        sys.exit(1)
    if not PG_DSN:
        print("[fatal] PG_DSN/DB_DSN env is required")
        sys.exit(1)

    print(f"[boot] plugin={REPL_PLUGIN} slot={SLOT} topic={TOPIC_ARN}")

    # One-off setup with safe rollback behavior
    try:
        ensure_slot_and_pub()
    except SystemExit:
        # propagate explicit fatal exits (e.g., wal2json unavailable)
        raise
    except Exception as e:
        print(f"[setup] Unexpected error:\n{e}\n{traceback.format_exc()}")
        # Do not proceed to streaming on failed setup
        sys.exit(1)

    # Streaming loop (single run; ECS will restart on exit)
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
        # Exit non-zero so ECS restarts task (circuit-breaker will show useful logs)
        sys.exit(1)


if __name__ == "__main__":
    main()

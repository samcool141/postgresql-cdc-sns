import os, json, time, math, boto3, psycopg2
from psycopg2.extras import RealDictCursor
from botocore.exceptions import ClientError

# ---------- Config ----------
TOPIC_ARN = os.getenv("TOPIC_ARN")
DB_DSN    = os.getenv("DB_DSN")

# How many outbox rows to CLAIM from DB per loop (DB-side batch, not SNS)
CLAIM_BATCH = int(os.getenv("BATCH", "500"))   # safe to keep large (e.g., 500-1000)

# Poll sleep when no rows found
SLEEP       = float(os.getenv("SLEEP", "0.5"))

# SNS limits & retries
SNS_BATCH_LIMIT = 10
MAX_RETRIES     = 3
BACKOFF_BASE    = 0.5  # seconds

sns = boto3.client("sns")

SQL_CLAIM = """
WITH cte AS (
  SELECT id
  FROM poc.outbox
  WHERE published_at IS NULL
  ORDER BY id
  FOR UPDATE SKIP LOCKED
  LIMIT %s
)
SELECT o.*
FROM poc.outbox o
JOIN cte ON cte.id = o.id
ORDER BY o.id;
"""

SQL_MARK = """
UPDATE poc.outbox
SET published_at = now(), sns_meta = %s
WHERE id = ANY(%s);
"""

def _chunk(seq, size):
    for i in range(0, len(seq), size):
        yield seq[i:i+size]

def _sns_publish_batch(entries):
    """
    Call sns.publish_batch with simple retries for transient errors.
    Returns the raw response (with Successful/Failed lists).
    """
    attempt = 0
    while True:
        try:
            return sns.publish_batch(TopicArn=TOPIC_ARN, PublishBatchRequestEntries=entries)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            # Retry on throttling / internal glitch
            if code in ("Throttling", "TooManyRequestsException", "InternalFailure", "ServiceUnavailable") and attempt < MAX_RETRIES:
                time.sleep(BACKOFF_BASE * (2 ** attempt))
                attempt += 1
                continue
            # Hard failure or retries exhausted -> raise
            raise

def publish_rows(rows):
    """
    Publishes rows to SNS FIFO in chunks of <= 10.
    rows: list of dicts from RealDictCursor with keys:
          id, table_name, op, customer_id, payload, created_at
    Returns:
      published_ids: list[int]
      meta: dict -> useful summary for sns_meta column
    """
    published_ids = []
    failed_ids    = []

    chunks = list(_chunk(rows, SNS_BATCH_LIMIT))
    meta_chunks = []

    for group in chunks:
        # Build per-call entries. Use stable 0..len-1 Id mapping for this chunk.
        entries = []
        id_map  = {}  # local chunk index -> outbox id
        for i, r in enumerate(group):
            body = {
                "schema_table": r["table_name"],
                "kind": r["op"],
                "customer_id": str(r["customer_id"]),
                "payload": r["payload"],
                "outbox_id": r["id"],
                "created_at": r["created_at"].isoformat() if hasattr(r["created_at"], "isoformat") else str(r["created_at"])
            }
            dedup = f"outbox:{r['id']}"
            entries.append({
                "Id": str(i),
                "Message": json.dumps(body, separators=(",", ":")),
                "MessageGroupId": str(r["customer_id"]),       # preserves per-customer order
                "MessageDeduplicationId": dedup
                # (Optional) MessageAttributes can be added here if you need them downstream
            })
            id_map[i] = r["id"]

        # Call SNS with retries for transient errors
        try:
            resp = _sns_publish_batch(entries)
        except ClientError as e:
            # Whole call failed -> none of this chunk is marked; let them be retried next loop
            meta_chunks.append({"chunk": len(meta_chunks), "size": len(group), "error": str(e)})
            failed_ids.extend([r["id"] for r in group])
            continue

        # Track successes/failures per entry
        ok   = {int(x["Id"]) for x in resp.get("Successful", [])}
        bad  = {int(x["Id"]) for x in resp.get("Failed", [])}

        for i in ok:
            published_ids.append(id_map[i])
        for i in bad:
            failed_ids.append(id_map[i])

        # Keep lightweight per-chunk meta (counts only)
        meta_chunks.append({
            "chunk": len(meta_chunks),
            "size": len(group),
            "successful": len(ok),
            "failed": len(bad)
        })

    meta = {
        "chunks": len(chunks),
        "claimed": len(rows),
        "published_ok": len(published_ids),
        "published_fail": len(failed_ids),
        "details": meta_chunks[:10]  # trim to keep row small; adjust as needed
    }
    return published_ids, meta

def main():
    if not TOPIC_ARN:
        raise RuntimeError("TOPIC_ARN env var is required")
    if not DB_DSN:
        raise RuntimeError("DB_DSN env var is required")

    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = False

    try:
        while True:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(SQL_CLAIM, (CLAIM_BATCH,))
                rows = cur.fetchall()

                if not rows:
                    conn.rollback()
                    time.sleep(SLEEP)
                    continue

                ok_ids, meta = publish_rows(rows)

                if ok_ids:
                    # Only mark the ones that actually published
                    cur.execute(SQL_MARK, (json.dumps(meta, separators=(",", ":")), ok_ids))
                    conn.commit()
                else:
                    # Nothing published from this claim; roll back so they remain pending
                    conn.rollback()

                # If partial failures occurred, they'll be picked up in the next loop via SKIP LOCKED
                # No extra sleep here; loop will immediately try to claim more rows.
    finally:
        conn.close()

if __name__ == "__main__":
    main()

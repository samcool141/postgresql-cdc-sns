import os, json, time, boto3, psycopg2
from psycopg2.extras import RealDictCursor

TOPIC_ARN = os.getenv("TOPIC_ARN")
DB_DSN    = os.getenv("DB_DSN")
BATCH     = int(os.getenv("BATCH","50"))      # rows per publish batch
SLEEP     = float(os.getenv("SLEEP","0.5"))   # seconds between polls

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

SQL_MARK = "UPDATE poc.outbox SET published_at = now(), sns_meta = %s WHERE id = ANY(%s);"

def publish_rows(rows):
  entries = []
  ids = []
  for idx, r in enumerate(rows):
    body = {
      "schema_table": r["table_name"],
      "kind": r["op"],
      "customer_id": str(r["customer_id"]),
      "payload": r["payload"],
      "outbox_id": r["id"],
      "created_at": r["created_at"].isoformat()
    }
    dedup = f"outbox:{r['id']}"
    entries.append({
      "Id": str(idx),
      "Message": json.dumps(body, separators=(",",":")),
      "MessageGroupId": str(r["customer_id"]),
      "MessageDeduplicationId": dedup
    })
    ids.append(r["id"])

  resp = sns.publish_batch(TopicArn=TOPIC_ARN, PublishBatchRequestEntries=entries)
  failed = resp.get("Failed", [])
  if failed:
    raise RuntimeError(f"SNS publish_batch failed: {failed}")
  return resp, ids

def main():
  conn = psycopg2.connect(DB_DSN)
  conn.autocommit = False
  try:
    while True:
      with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(SQL_CLAIM, (BATCH,))
        rows = cur.fetchall()

        if not rows:
          conn.rollback()
          time.sleep(SLEEP)
          continue

        resp, ids = publish_rows(rows)
        cur.execute(SQL_MARK, (json.dumps(resp), ids))
        conn.commit()
  finally:
    conn.close()

if __name__ == "__main__":
  main()

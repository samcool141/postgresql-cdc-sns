import os, json, boto3, psycopg2
from psycopg2.extras import LogicalReplicationConnection

TOPIC_ARN = os.getenv("TOPIC_ARN")               # arn:aws:sns:REGION:ACCT:customer-sns.fifo
DB_DSN    = os.getenv("DB_DSN")                  # "host=... dbname=... user=... password=..."
SLOT      = os.getenv("SLOT", "poc_slot")

sns = boto3.client("sns")

PK = {
  ("poc","customer"): "customer_id",
  ("poc","transaction"): "tx_id",
  ("poc","subscription"): "sub_id",
  ("poc","invoice"): "inv_id",
  ("poc","card"): "card_id"
}

def get_col(change, name):
    names = change.get("columnnames",[]) or []
    vals  = change.get("columnvalues",[]) or []
    if name in names: return vals[names.index(name)]
    old  = change.get("oldkeys") or {}
    on   = old.get("keynames") or []
    ov   = old.get("keyvalues") or []
    if name in on: return ov[on.index(name)]
    return None

def get_customer(change):
    # for 'customer' table: its own id; others: FK
    return get_col(change, "customer_id")

class StreamHandler:
    def __init__(self, batch_size=10):
        self.batch=[]
        self.batch_size=batch_size

    def flush(self):
        if not self.batch: return
        entries=[]
        for i,body in enumerate(self.batch):
            entries.append({
                "Id": str(i),
                "Message": json.dumps(body, separators=(",",":")),
                "MessageGroupId": str(body["customer_id"]),
                "MessageDeduplicationId": body["dedup_id"]
            })
        resp = sns.publish_batch(TopicArn=TOPIC_ARN, PublishBatchRequestEntries=entries)
        if resp.get("Failed"):
            raise RuntimeError(f"SNS publish_batch partial failure: {resp['Failed']}")
        self.batch.clear()

    def __call__(self, msg):
        payload = json.loads(msg.payload)  # wal2json JSON
        lsn = payload.get("nextlsn") or payload.get("next_lsn")
        ts  = payload.get("timestamp")
        for ch in payload.get("change",[]):
            sch, tbl, kind = ch.get("schema"), ch.get("table"), ch.get("kind")
            if (sch,tbl) not in PK: 
                continue
            gid = get_customer(ch)
            if not gid:  # ignore rows without customer_id (shouldn't happen in your schema)
                continue
            pkv = get_col(ch, PK[(sch,tbl)])
            body = {
              "schema": sch, "table": tbl, "kind": kind,
              "lsn": lsn, "commit_ts": ts, "customer_id": gid,
              "columns": ch.get("columnnames"), "values": ch.get("columnvalues"),
              "oldkeys": ch.get("oldkeys"),
              "dedup_id": f"{lsn}:{sch}.{tbl}:{pkv}"
            }
            self.batch.append(body)
            if len(self.batch) >= self.batch_size:
                self.flush()
        msg.cursor.send_feedback(flush_lsn=msg.data_start)

def main():
    opts = {
      "format-version": "2",
      "include-lsn": "true",
      "include-timestamp": "true",
      "add-tables": 'poc.customer,poc."transaction",poc.subscription,poc.invoice,poc.card'
    }
    with psycopg2.connect(DB_DSN, connection_factory=LogicalReplicationConnection) as conn:
        cur = conn.cursor()
        # ok if slot already exists
        try:
            cur.create_replication_slot(SLOT, output_plugin="wal2json")
        except Exception:
            pass
        handler = StreamHandler(batch_size=10)
        cur.start_replication(slot_name=SLOT, options=opts, decode=True)
        cur.consume_stream(handler)

if __name__ == "__main__":
    main()

import os, json, boto3, psycopg2
from psycopg2.extras import LogicalReplicationConnection
from pgoutput import Decoder  # pip install pgoutput

TOPIC_ARN = os.getenv("TOPIC_ARN")
DB_DSN    = os.getenv("DB_DSN")
SLOT      = os.getenv("SLOT","poc_slot")
PUBLICATION = os.getenv("PUBLICATION","poc_pub")

sns = boto3.client("sns")

# Map PK column names (used for dedup id)
PK = {
  ("poc","customer"): "customer_id",
  ("poc","transaction"): "tx_id",
  ("poc","subscription"): "sub_id",
  ("poc","invoice"): "inv_id",
  ("poc","card"): "card_id"
}

def publish_batch(batch):
    if not batch: return
    entries = []
    for i, body in enumerate(batch):
        entries.append({
            "Id": str(i),
            "Message": json.dumps(body, separators=(",",":")),
            "MessageGroupId": str(body["customer_id"]),
            "MessageDeduplicationId": body["dedup_id"],
        })
    resp = sns.publish_batch(TopicArn=TOPIC_ARN, PublishBatchRequestEntries=entries)
    if resp.get("Failed"):
        raise RuntimeError(f"SNS publish_batch failed: {resp['Failed']}")

def main():
    # Connection for logical replication
    conn = psycopg2.connect(DB_DSN, connection_factory=LogicalReplicationConnection)
    conn.autocommit = True  # important: replication commands shouldn’t be inside a txn
    cur = conn.cursor()

    # Ensure slot exists (pgoutput)
    try:
        cur.create_replication_slot(SLOT, output_plugin="pgoutput")
    except psycopg2.Error:
        # Ignore "already exists" or other errors; proceed to start_replication
        pass

    # Start replication with pgoutput
    # Options: proto_version=1, publication_names=<your pub name>
    opts = {"proto_version":"1", "publication_names": PUBLICATION}

    decoder = Decoder()  # maintains relation (schema) cache for pgoutput

    batch, batch_size = [], 10

    def on_message(msg):
        # msg.payload is bytes; let pgoutput decode it
        for change in decoder.decode(msg.payload):
            if change["action"] not in ("I","U","D"):
                continue
            rel = change["relation"]
            schema, table = rel["schema"], rel["name"]
            if (schema, table) not in PK:
                continue

            # Build row dicts by column name
            cols = [c["name"] for c in rel["columns"]]
            if change["action"] == "I":
                row = dict(zip(cols, change["new"]["values"]))
                kind = "insert"
            elif change["action"] == "U":
                row = dict(zip(cols, change["new"]["values"]))
                kind = "update"
            else:  # "D"
                # deleted rows only have old key values
                row = dict(zip(change["oldkeys"]["keynames"], change["oldkeys"]["keyvalues"]))
                kind = "delete"

            # Customer id must be present to form the MessageGroupId
            customer_id = row.get("customer_id")
            if not customer_id:
                # skip rows without customer_id
                continue

            pkcol = PK[(schema, table)]
            pkval = row.get(pkcol)

            # LSN & commit ts available on message
            lsn = getattr(msg, "data_start", None)
            commit_ts = getattr(msg, "wal_end", None)  # pgoutput doesn’t carry wal2json timestamp; optional

            body = {
                "schema": schema,
                "table": table,
                "kind": kind,
                "lsn": str(lsn) if lsn else "",
                "commit_ts": "",            # optional (pgoutput doesn’t include timestamp text)
                "customer_id": str(customer_id),
                "columns": cols,
                "row": row,
                "dedup_id": f"{lsn}:{schema}.{table}:{pkval}"
            }

            batch.append(body)
            if len(batch) >= batch_size:
                publish_batch(batch)
                batch.clear()

        # Acknowledge up to this LSN
        msg.cursor.send_feedback(flush_lsn=msg.data_start)

    cur.start_replication(slot_name=SLOT, options=opts, decode=False, callback=on_message)

if __name__ == "__main__":
    main()

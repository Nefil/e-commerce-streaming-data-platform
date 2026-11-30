import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from contract import FIELDS, decode
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName('shop-cdc')
         .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
         .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
         .config('spark.sql.catalog.lake.type', 'rest')
         .config('spark.sql.catalog.lake.uri', 'http://catalog:8181')
         .config('spark.sql.catalog.lake.io-impl', 'org.apache.iceberg.aws.s3.S3FileIO')
         .config('spark.sql.catalog.lake.s3.endpoint', 'http://minio:9000')
         .config('spark.sql.catalog.lake.s3.path-style-access', 'true')
         .config('spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '3')
         .getOrCreate())
spark.sparkContext.addPyFile('/jobs/contract.py')
sql = spark.sql
for layer in ('bronze', 'silver'):
    sql(f'CREATE NAMESPACE IF NOT EXISTS lake.{layer}')
raw_columns = 'topic string, partition_id int, kafka_offset bigint, kafka_time timestamp, key string, value string'
for table, columns in [('events', raw_columns), ('dlq', raw_columns + ', error string')]:
    sql(f'CREATE TABLE IF NOT EXISTS lake.bronze.{table} ({columns}) USING iceberg')
for entity, fields in FIELDS.items():
    columns = ', '.join(f'{name} {kind}' for name, kind in fields.items())
    sql(f'CREATE TABLE IF NOT EXISTS lake.silver.{entity} (id bigint, {columns}, lsn bigint, seq bigint, kafka_offset bigint, deleted boolean) USING iceberg')

parser = F.udf(decode, 'entity string, id long, op string, lsn long, seq long, payload string, error string')
gold_statements = [s.strip() for s in Path('/analytics/gold.sql').read_text().split(';') if s.strip()]


def refresh_gold(execute):
    for statement in gold_statements:
        execute(statement)


refresh_gold(sql)
metrics = {'processed_total': 0, 'invalid_total': 0, 'batch_seconds': 0, 'offset_lag': 0}
starts = Path('/checkpoints/process-starts')
previous_starts = int(starts.read_text()) if starts.exists() else 0
starts.write_text(str(previous_starts + 1))
metrics['restarts'] = previous_starts


def merge_raw(batch_sql, table, view):
    batch_sql(f'''MERGE INTO lake.bronze.{table} t USING {view} s ON t.topic=s.topic
            AND t.partition_id=s.partition_id AND t.kafka_offset=s.kafka_offset
            WHEN NOT MATCHED THEN INSERT *''')


def process(batch, batch_id):
    started = time.monotonic()
    batch_sql = batch.sparkSession.sql
    raw = batch.selectExpr('topic', 'partition AS partition_id', 'offset AS kafka_offset', 'timestamp AS kafka_time', 'CAST(key AS STRING) AS key', 'CAST(value AS STRING) AS value').persist()
    parsed = raw.withColumn('cdc', parser('topic', 'key', 'value')).select('*', 'cdc.*').drop('cdc').persist()
    try:
        raw.createOrReplaceTempView('incoming')
        merge_raw(batch_sql, 'events', 'incoming')
        bad = parsed.where('error IS NOT NULL').select(*raw.columns, 'error')
        bad.createOrReplaceTempView('invalid')
        merge_raw(batch_sql, 'dlq', 'invalid')
        parsed.createOrReplaceTempView('changes')
        entities = parsed.where("error IS NULL AND op <> 't'").select('entity').distinct().collect()
        for (entity,) in entities:
            columns = ', '.join(f"CAST(get_json_object(payload,'$.{name}') AS {kind}) AS {name}" for name, kind in FIELDS[entity].items())
            batch_sql(f'''MERGE INTO lake.silver.{entity} t USING (
                SELECT id, {columns}, lsn, seq, kafka_offset, op='d' AS deleted FROM (
                    SELECT *, row_number() OVER (PARTITION BY id ORDER BY lsn DESC, seq DESC, kafka_offset DESC) AS rn
                    FROM changes WHERE entity='{entity}' AND op <> 't' AND error IS NULL
                ) WHERE rn=1
            ) s ON t.id=s.id WHEN MATCHED AND (s.lsn>t.lsn OR (s.lsn=t.lsn AND
                (s.seq>t.seq OR (s.seq=t.seq AND s.kafka_offset>t.kafka_offset)))) THEN UPDATE SET *
              WHEN NOT MATCHED THEN INSERT *''')
        if entities:
            refresh_gold(batch_sql)
        metrics['processed_total'] += raw.count()
        metrics['invalid_total'] += bad.count()
        metrics['batch_seconds'] = time.monotonic() - started
    finally:
        parsed.unpersist()
        raw.unpersist()


source = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', 'kafka:9092')
          .option('subscribePattern', 'ecommerce\\.public\\.(' + '|'.join(FIELDS) + ')')
          .option('startingOffsets', 'earliest').option('failOnDataLoss', 'true')
          .option('maxOffsetsPerTrigger', 5000).load())
query = (source.writeStream.foreachBatch(process).option('checkpointLocation', '/checkpoints/shop-v1')
         .trigger(processingTime='10 seconds').start())


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        progress = query.lastProgress or {}
        for src in progress.get('sources', []):
            end, latest = (src.get(key) or {} for key in ('endOffset', 'latestOffset'))
            end = json.loads(end) if isinstance(end, str) else end
            latest = json.loads(latest) if isinstance(latest, str) else latest
            if end and latest:
                metrics['offset_lag'] = sum(max(0, n-end.get(t, {}).get(p, 0)) for t, parts in latest.items() for p, n in parts.items())
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; version=0.0.4')
        self.end_headers()
        self.wfile.write(''.join(f'shop_{k} {v}\n' for k, v in metrics.items()).encode())


Thread(target=ThreadingHTTPServer(('0.0.0.0', 9108), MetricsHandler).serve_forever, daemon=True).start()
query.awaitTermination()
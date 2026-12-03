"""Delta date partitions, small JSON receipts and the local Spark session."""
import json

from pyspark.sql import SparkSession


def session():
    spark = (SparkSession.builder.appName("TelecomPulse lakehouse")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "24")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


class Store:
    def __init__(self, spark, base):
        self.spark = spark
        self.base = base
        self.jvm = spark._jvm
        self.path = self.jvm.org.apache.hadoop.fs.Path
        self.fs = self.path(self.base).getFileSystem(spark._jsc.hadoopConfiguration())

    def exists(self, uri):
        return self.fs.exists(self.path(uri))

    def read_json(self, uri):
        stream = self.fs.open(self.path(uri))
        try:
            text = self.jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
            return json.loads(text)
        finally:
            stream.close()

    def write_json(self, uri, record):
        payload = json.dumps(record, sort_keys=True, indent=2).encode("utf-8")
        stream = self.fs.create(self.path(uri), False)
        try:
            stream.write(bytearray(payload))
        finally:
            stream.close()


def write_day(df, uri, day):
    (df.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"activity_date = '{day}'")
     .partitionBy("activity_date").save(uri))


def ensure_file_id_column(spark, store, uri):
    """Explicit additive migration for an existing Silver table without lineage."""
    if store.exists(uri + "/_delta_log"):
        if "source_file_id" not in spark.read.format("delta").load(uri).columns:
            spark.sql(f"ALTER TABLE delta.`{uri}` ADD COLUMNS (source_file_id BIGINT)")


def read_day(spark, uri, day):
    return spark.read.format("delta").load(uri).where(f"activity_date = '{day}'")

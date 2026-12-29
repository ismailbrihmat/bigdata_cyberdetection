import os
import sys

# === VARIABLES D'ENVIRONNEMENT (Windows / PySpark) ===
os.environ["HADOOP_HOME"] = r"D:\hadoop"
os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
# =====================================================

from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import joblib
import numpy as np
from pymongo import MongoClient

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeansModel
from pyspark.ml.util import JavaMLReader

# ================= CONFIGURATION =================
MODELS_DIR = Path(__file__).resolve().parent / "Models"
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "network-traffic"

MONGO_DB = "cyberdetection"
MONGO_COLLECTION = "alerts"
# =================================================

def load_spark_models(models_dir):
    # Ce PipelineModel ne contient que des étapes JVM. Son lecteur PySpark
    # générique lance un worker Python pour détecter le format des métadonnées.
    prep_pipeline = JavaMLReader(PipelineModel).load(str(models_dir / "prep_pipeline"))
    kmeans_model = KMeansModel.load(str(models_dir / "kmeans_model"))
    return prep_pipeline, kmeans_model


def process_batch(
    batch_df, batch_id, *, selected_cols, prep_pipeline, kmeans_model, iso_forest, alerts_col
):
    # Le schéma fixe accepte les nombres JSON et les chaînes numériques.
    schema = StructType(
        [StructField(name, StringType()) for name in [*selected_cols, "Label", "_corrupt_record"]]
    )
    decoded = batch_df.select(F.from_json(F.col("value").cast("string"), schema).alias("flow"))
    df = (
        decoded.where(F.col("flow").isNotNull() & F.col("flow._corrupt_record").isNull())
        .select(
            *(F.expr(f"try_cast(flow.`{name}` as double)").alias(name) for name in selected_cols),
            F.coalesce(F.col("flow.Label"), F.lit("UNKNOWN")).alias("Label"),
        )
        .fillna(0.0, subset=selected_cols)
    )

    # Étapes 2 & 3 : prep_pipeline -> K-Means
    df_scaled = prep_pipeline.transform(df)
    df_km = kmeans_model.transform(df_scaled)

    # Étape 4 : Isolation Forest (en driver sur le micro-batch)
    rows = df_km.select(
        "features", "cluster", "Label",
        "Destination Port", "Total Fwd Packets", "Flow Bytes/s"
    ).collect()
    if not rows:
        return

    X = np.array([r["features"].toArray() for r in rows])
    preds_if = iso_forest.predict(X)  # -1 = anomalie, 1 = normal

    # Règle de décision : Cluster 2 (attaque massive) OU Isolation Forest == -1
    alerts_to_insert = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for idx, r in enumerate(rows):
        cluster = int(r["cluster"])
        iso_pred = int(preds_if[idx])

        if cluster == 2 or iso_pred == -1:
            severity = "HIGH" if (cluster == 2 and iso_pred == -1) else "MEDIUM"
            alerts_to_insert.append({
                "timestamp": now_iso,
                "cluster": cluster,
                "isolation_forest": iso_pred,
                "severity": severity,
                "true_label": str(r["Label"]),
                "status": "NEW",
                "destination_port": int(r["Destination Port"]),
                "total_fwd_packets": int(r["Total Fwd Packets"]),
                "flow_bytes_per_sec": round(float(r["Flow Bytes/s"]), 2),
            })

    if alerts_to_insert:
        alerts_col.insert_many(alerts_to_insert)
        print(f"[Batch {batch_id}] {len(alerts_to_insert)} / {len(rows)} alertes insérées dans MongoDB.")
    else:
        print(f"[Batch {batch_id}] {len(rows)} flux traités — aucune alerte.")


def mongo_uri():
    if uri := os.environ.get("MONGODB_URI"):
        return uri
    credentials = MODELS_DIR / "atlas-credentials.env"
    if credentials.is_file():
        for line in credentials.read_text(encoding="utf-8-sig").splitlines():
            name, _, value = line.partition("=")
            if name.strip() == "MONGODB_URI" and value.strip():
                return value.strip().strip("\"'")
    raise RuntimeError("Définissez MONGODB_URI dans PowerShell ou Models/atlas-credentials.env.")


def main():
    selected_cols = joblib.load(MODELS_DIR / "selected_cols.pkl")
    iso_forest = joblib.load(MODELS_DIR / "isolation_forest.pkl")
    uri = mongo_uri()
    spark = (
        SparkSession.builder
        .appName("CyberAttackStreaming")
        .master("local[1]")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.python.worker.reuse", "false")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        prep_pipeline, kmeans_model = load_spark_models(MODELS_DIR)
        raw_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BROKER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "latest")
            .load()
        )
        with MongoClient(uri) as mongo_client:
            handle_batch = partial(
                process_batch,
                selected_cols=selected_cols,
                prep_pipeline=prep_pipeline,
                kmeans_model=kmeans_model,
                iso_forest=iso_forest,
                alerts_col=mongo_client[MONGO_DB][MONGO_COLLECTION],
            )
            query = (
                raw_stream.writeStream.foreachBatch(handle_batch)
                .option("checkpointLocation", str(MODELS_DIR / "checkpoint_kafka"))
                .start()
            )
            print(f"Streaming démarré — en attente de messages sur '{KAFKA_TOPIC}'...")
            try:
                query.awaitTermination()
            finally:
                if query.isActive:
                    query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

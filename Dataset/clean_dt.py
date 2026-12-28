import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# 1. Initialisation de la session Spark
spark = SparkSession.builder \
    .appName("CIC-IDS-2017 Cleaning") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Chemins (utilisation de r"..." pour éviter l'erreur unicodeescape sous Windows)
input_dir = r"D:\Professionnel\UPF Genie Info\Big Data\Exam final\Dataset\*.csv"
output_base = r"D:\Professionnel\UPF Genie Info\Big Data\Exam final\Dataset_Clean"

print("1/6 - Lecture des fichiers CSV...")
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(input_dir)

print(f"Lignes brutes chargées : {df.count()}")

# 3. Nettoyage des noms de colonnes (suppression des espaces au début/fin)
for col_name in df.columns:
    df = df.withColumnRenamed(col_name, col_name.strip())

# Suppression de la colonne dupliquée si elle existe
dup_cols = ["Fwd Header Length.1", "Fwd Header Length_1"]
for c in dup_cols:
    if c in df.columns:
        df = df.drop(c)

# 4. Cast des colonnes numériques en DoubleType et gestion de Infinity / NaN
print("2/6 - Nettoyage des valeurs Infinity, NaN et Null...")
feature_cols = [c for c in df.columns if c != "Label"]

for c in feature_cols:
    df = df.withColumn(c, F.col(c).cast(DoubleType()))
    # Remplace Infinity et -Infinity par None pour pouvoir les filtrer proprement
    df = df.withColumn(
        c,
        F.when(
            (F.col(c) == float("inf")) | (F.col(c) == float("-inf")) | F.isnan(F.col(c)),
            None
        ).otherwise(F.col(c))
    )

# Supprime les lignes contenant des null (anciennes Infinity / NaN / lignes corrompues)
df = df.dropna()

# 5. Nettoyage des doublons exacts et de la colonne Label
print("3/6 - Suppression des doublons...")
df = df.withColumn("Label", F.trim(F.col("Label")))
df = df.dropDuplicates()

clean_count = df.count()
print(f"Lignes après nettoyage : {clean_count}")

print("Répartition des classes (Label) :")
df.groupBy("Label").count().orderBy(F.desc("count")).show(truncate=False)

# 6. Sauvegarde globale en Parquet
print("4/6 - Sauvegarde du dataset nettoyé en Parquet...")
df.write.mode("overwrite").parquet(os.path.join(output_base, "full_clean.parquet"))

# 7. Split 80% Train (K-Means / Isolation Forest) / 20% Stream (Kafka)
print("5/6 - Séparation 80% Train / 20% Stream Kafka...")
train_df, stream_df = df.randomSplit([0.8, 0.2], seed=42)

train_df.write.mode("overwrite").parquet(os.path.join(output_base, "train_80.parquet"))
stream_df.write.mode("overwrite").parquet(os.path.join(output_base, "stream_20.parquet"))

print("6/6 - Terminé !")
print(f"Train (80%) : {train_df.count()} lignes")
print(f"Stream (20%) : {stream_df.count()} lignes")
print(f"Fichiers sauvegardés dans : {output_base}")

spark.stop()
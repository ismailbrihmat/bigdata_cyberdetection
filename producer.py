import json
import time
import pandas as pd
from kafka import KafkaProducer

# Configuration
KAFKA_BROKER = "localhost:9092"
TOPIC = "network-traffic"
STREAM_FILE = r"D:\Professionnel\UPF Genie Info\Big Data\Exam final\Dataset_Clean\stream_20.parquet"
DELAY_SECONDS = 0.05  # 20 flux/seconde pour la démo (réduis à 0.01 si tu veux plus vite)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Chargement de {STREAM_FILE}...")
df = pd.read_parquet(STREAM_FILE)
print(f"{len(df)} flux prêts à être envoyés vers le topic '{TOPIC}'.")

for i, row in df.iterrows():
    message = row.to_dict()
    producer.send(TOPIC, value=message)
    if (i + 1) % 100 == 0:
        print(f"Envoyé : {i + 1} flux...")
    time.sleep(DELAY_SECONDS)

producer.flush()
producer.close()
print("Envoi terminé.")
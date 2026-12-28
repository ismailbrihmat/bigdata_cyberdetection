# Détection de cyberattaques en temps réel

Pipeline Kafka, PySpark Structured Streaming et MongoDB Atlas. Le producteur
lit les flux Parquet et les publie sur `network-traffic`. Le consommateur
applique les modèles Spark et Isolation Forest, puis écrit les alertes dans
`cyberdetection.alerts`.

Installez Git LFS avant de cloner pour récupérer les fichiers de données.
Sous PowerShell, avec Kafka démarré et la variable `MONGODB_URI` définie,
lancez `python streaming_app.py`, puis `python producer.py` dans un
deuxième terminal.

## Source des données

[CICIDS2017 – Canadian Institute for Cybersecurity](https://www.unb.ca/cic/datasets/ids-2017.html)

Iman Sharafaldin, Arash Habibi Lashkari et Ali A. Ghorbani,
« Toward Generating a New Intrusion Detection Dataset and Intrusion Traffic
Characterization », ICISSP, 2018.

# CyberDetection — Du trafic réseau au tableau de bord Spring Boot

**Rapport technique · Version du projet `c743299`**

Le pipeline Python existant détecte les flux réseau suspects et enregistre les alertes dans MongoDB Atlas. J’ai ajouté une application Spring Boot qui permet aux analystes de consulter ces alertes, de suivre leur répartition et de mettre à jour leur statut.

**La collection `cyberdetection.alerts` relie les deux applications.** Python y crée les alertes. Spring Boot les lit et y enregistre les décisions des analystes. Tant que la base reste accessible, le tableau de bord peut afficher l’historique même si le producteur Kafka est arrêté.

## 1. Schéma du parcours des données

```mermaid
flowchart TD
    A["CIC-IDS-2017 · stream_20.parquet"] --> B["Producteur Python"]
    B -->|"Un message JSON par flux"| C["Kafka · network-traffic"]
    C --> D["PySpark · décodage et préparation par micro-lots"]
    D --> E["K-Means et Isolation Forest"]
    E --> F{"Cluster 2 ou anomalie ?"}
    F -->|Non| G["Aucune alerte enregistrée"]
    F -->|Oui| H["Sévérité HIGH ou MEDIUM et statut NEW"]
    H -->|"PyMongo · insert_many"| I[("MongoDB Atlas · cyberdetection.alerts")]
    I -->|"Alertes filtrées et comptages"| J["Spring Boot"]
    J -->|"Page Thymeleaf et données Chart.js"| K["Tableau de bord"]
    K -->|"POST · changement de statut"| J
    J -->|"Mise à jour du statut par identifiant"| I
```

## 2. Du flux réseau à la détection

### Étape 1 — Rejouer les flux enregistrés

Le script [producer.py](producer.py) utilise pandas pour lire le fichier nettoyé `Dataset_Clean/stream_20.parquet`, issu du jeu de données CIC-IDS-2017. Chaque ligne représente un flux réseau. Le producteur convertit la ligne en dictionnaire Python, la sérialise en JSON, puis encode le message en UTF-8 avant de l’envoyer au topic Kafka `network-traffic` sur `localhost:9092`.

Une pause de 0,05 seconde entre les envois permet de simuler un trafic d’environ 20 flux par seconde. À la fin de la lecture, le producteur termine les envois en attente avant de fermer la connexion.

### Étape 2 — Décoder et nettoyer les données par micro-lots

Avec Spark Structured Streaming, [streaming_app.py](streaming_app.py) s’abonne au même topic Kafka. Spark regroupe les messages reçus en petits lots et appelle la fonction `process_batch` pour chacun d’eux.

Au premier démarrage, le paramètre `startingOffsets = latest` indique à Spark de lire les nouveaux messages. Pour la démonstration, il faut donc démarrer le consommateur avant le producteur. Spark conserve ensuite sa position de lecture dans `Models/checkpoint_kafka` afin de reprendre le traitement après un arrêt.

Pour chaque lot, Spark effectue quatre opérations.

1. Il décode les messages JSON selon un schéma construit à partir des variables sélectionnées dans `Models/selected_cols.pkl`.
2. Il écarte les messages illisibles ou signalés comme corrompus.
3. Il convertit les variables numériques en nombres à double précision et remplace les valeurs manquantes ou impossibles à convertir par `0.0`.
4. Il conserve séparément l’étiquette d’origine `Label`. Si elle manque, il lui attribue la valeur `UNKNOWN`.

### Étape 3 — Appliquer les modèles entraînés

Le traitement en continu charge les modèles déjà entraînés dans le dossier [Models](Models/). Les nouveaux flux passent par les mêmes étapes de préparation que celles utilisées lors de l’entraînement.

| Composant | Traitement | Résultat |
| --- | --- | --- |
| VectorAssembler | Regroupe les variables numériques dans l’ordre attendu par les modèles. | Un vecteur par flux |
| StandardScaler | Applique les paramètres de mise à l’échelle appris pendant l’entraînement. | Vecteur standardisé `features` |
| K-Means | Affecte le flux à un groupe selon ses caractéristiques. Le projet considère le groupe 2 comme suspect. | `cluster` égal à 0, 1 ou 2 |
| Isolation Forest | Évalue si le même vecteur présente un comportement inhabituel. | `-1` pour une anomalie ou `1` pour un flux normal |

Spark exécute la préparation et K-Means. Le processus principal de Spark, appelé *driver*, récupère ensuite les vecteurs, les groupes et les étiquettes avec `collect()`. Il construit un tableau NumPy et exécute Isolation Forest localement. Chaque micro-lot doit donc tenir dans la mémoire du driver.

### Étape 4 — Décider si le flux déclenche une alerte

Un seul signal suffit pour créer une alerte de sévérité moyenne. Lorsque les deux modèles signalent le même flux, la sévérité devient élevée.

| Groupe K-Means | Isolation Forest | Décision |
| --- | --- | --- |
| 2 | -1 | Enregistrer une alerte `HIGH` |
| 2 | 1 | Enregistrer une alerte `MEDIUM` |
| 0 ou 1 | -1 | Enregistrer une alerte `MEDIUM` |
| 0 ou 1 | 1 | Ignorer le flux |

L’étiquette d’origine du jeu de données n’intervient pas dans cette décision. Un flux étiqueté `BENIGN` peut donc déclencher une alerte. On parle alors de **faux positif**.

## 3. Envoi des alertes à MongoDB Atlas

Le script de traitement ouvre une connexion avec le client PyMongo. Il cherche `MONGODB_URI` dans les variables d’environnement, puis dans `Models/atlas-credentials.env` si la variable est absente. Il sélectionne la base `cyberdetection` et transmet la collection `alerts` à la fonction de traitement des lots.

```python
# Extrait simplifié de streaming_app.py
alerts_col = mongo_client["cyberdetection"]["alerts"]
if alerts_to_insert:
    alerts_col.insert_many(alerts_to_insert)
```

Le script constitue une liste des alertes du lot. Si cette liste contient au moins une alerte, il appelle `insert_many` pour les enregistrer ensemble. Chaque document reçoit un identifiant unique `ObjectId`.

Toutes les alertes d’un même lot partagent le même horodatage UTC. Celui-ci indique le moment où le programme a créé les alertes. L’heure de capture initiale du trafic peut être différente.

### Exemple suivi — Un flux légitime déclenche une alerte

Supposons que K-Means attribue le flux au groupe 1 et qu’Isolation Forest renvoie `-1`. Seul Isolation Forest signale une anomalie. Le programme crée donc une alerte `MEDIUM`, même si le jeu de données classe le flux comme légitime. Voici le document illustratif au format JSON étendu de MongoDB.

```json
{
  "_id": { "$oid": "123456789012345678901234" },
  "timestamp": "2026-12-28T02:28:24.475260+00:00",
  "cluster": 1,
  "isolation_forest": -1,
  "severity": "MEDIUM",
  "true_label": "BENIGN",
  "status": "NEW"
}
```

Le document conserve les résultats des modèles, l’étiquette de référence et le statut de l’enquête. Pour retrouver les caractéristiques détaillées du flux, il faut revenir au jeu de données d’origine. Le vecteur complet et l’identifiant de la ligne source ne figurent pas dans l’alerte.

## 4. Connexion de Spring Boot aux données

### Étape 5 — Configurer l’accès à MongoDB

J’ai ajouté trois dépendances dans [pom.xml](cyber-dashboard/pom.xml). Spring Web reçoit les requêtes HTTP, Spring Data MongoDB gère les échanges avec la base et Thymeleaf génère les pages HTML.

Le fichier [application.properties](cyber-dashboard/src/main/resources/application.properties) définit les paramètres de connexion.

```properties
spring.config.import=optional:file:./local.properties
spring.data.mongodb.uri=${MONGODB_URI}
spring.data.mongodb.database=cyberdetection
```

Lorsque l’application démarre depuis le dossier `cyber-dashboard`, Spring récupère `MONGODB_URI` dans l’environnement ou dans `local.properties`. Git ignore ce fichier local afin de garder les identifiants hors du dépôt.

Python et Java peuvent utiliser la même variable d’environnement. Si chaque application utilise son propre fichier de configuration, les deux URI doivent désigner le même cluster Atlas pour que les nouvelles alertes apparaissent dans le tableau de bord.

### Étape 6 — Faire correspondre les documents MongoDB aux objets Java

Dans [Alert.java](cyber-dashboard/src/main/java/com/cyber/dashboard/Alert.java), l’annotation `@Document(collection = "alerts")` associe le type Java `Alert` à la collection. Spring Data convertit chaque document lu en un objet Java selon les correspondances suivantes.

| Champ MongoDB | Champ Java | Utilisation |
| --- | --- | --- |
| `_id` | `id` avec `@Id` | Identifier l’alerte à modifier |
| `timestamp` | `timestamp` | Trier les alertes et afficher l’heure en UTC |
| `cluster` | `cluster` | Afficher le groupe attribué par K-Means |
| `isolation_forest` | `isolationForest` avec `@Field` | Afficher la prédiction d’Isolation Forest |
| `true_label` | `trueLabel` avec `@Field` | Comparer la détection à l’étiquette d’origine |
| `severity` et `status` | `severity` et `status` | Distinguer la gravité de l’alerte de l’avancement de l’enquête |

### Étape 7 — Interroger la base et afficher les résultats

Lorsque l’analyste ouvre le [tableau de bord](http://localhost:8080/), le navigateur envoie une requête `GET /`. Le contrôleur [AlertController.java](cyber-dashboard/src/main/java/com/cyber/dashboard/AlertController.java) construit les critères de recherche à partir de la sévérité, du statut, du résultat et du texte saisi.

Par exemple, la requête `/?severity=MEDIUM&status=NEW&result=BENIGN` permet de retrouver les alertes qui correspondent à notre exemple.

Le contrôleur utilise `MongoTemplate` pour exécuter deux requêtes qui partagent les mêmes filtres.

1. **Calcul des indicateurs.** MongoDB sélectionne les documents correspondants, les regroupe par sévérité, statut, groupe K-Means et étiquette d’origine, puis compte les documents de chaque groupe. Java additionne ces effectifs pour alimenter les cinq indicateurs et les deux graphiques.
2. **Chargement du tableau.** MongoDB trie les alertes par horodatage décroissant, puis par identifiant décroissant en cas d’égalité. La requête saute les pages précédentes et renvoie au maximum 50 documents. Si 120 alertes correspondent aux filtres, la première page présente 50 lignes et les indicateurs portent sur les 120 alertes.

Le modèle [index.html](cyber-dashboard/src/main/resources/templates/index.html) affiche les indicateurs et les lignes du tableau. Le script [dashboard.js](cyber-dashboard/src/main/resources/static/dashboard.js) utilise Chart.js pour représenter la répartition par sévérité et par groupe K-Means.

| Indicateur | Calcul sur les alertes filtrées |
| --- | --- |
| Total des alertes | Nombre de documents correspondants |
| Alertes critiques | Nombre d’alertes de sévérité `HIGH` |
| Attaques réelles | Total moins le nombre d’alertes étiquetées `BENIGN` |
| Faux positifs | Nombre d’alertes dont `true_label` vaut `BENIGN` |
| Nouvelles alertes | Nombre d’alertes au statut `NEW` |

**Limite d’interprétation.** Le calcul actuel des « attaques réelles » inclut les étiquettes `UNKNOWN`. Pour mesurer les attaques confirmées, il faudrait compter séparément les cas sans étiquette connue. Par ailleurs, la collection ne contient que les flux ayant déclenché une alerte. Elle ne permet donc pas, à elle seule, de compter les attaques manquées.

**Actualisation.** Le pipeline traite les données en continu. Le navigateur récupère les nouvelles alertes lors d’une actualisation, d’un changement de filtre ou de page, ou après une modification de statut. Un onglet laissé ouvert sans interaction conserve les données du dernier chargement.

## 5. Enregistrement d’une décision de l’analyste

### Étape 8 — Mettre à jour un seul document

Reprenons notre exemple. Lorsque l’analyste choisit **In Progress** dans le menu de la ligne, le navigateur envoie cette requête à Spring Boot.

```http
POST /alerts/123456789012345678901234/status HTTP/1.1
X-Requested-With: Dashboard
Content-Type: application/x-www-form-urlencoded

status=IN_PROGRESS
```

Le contrôleur vérifie le format de l’identifiant et accepte les statuts `NEW`, `IN_PROGRESS` et `RESOLVED`. L’interface [AlertRepository.java](cyber-dashboard/src/main/java/com/cyber/dashboard/AlertRepository.java) étend `MongoRepository`. Sa méthode `changeStatus` sélectionne le document par son identifiant et modifie uniquement le champ `status`. L’opération MongoDB équivalente est la suivante.

```javascript
db.alerts.updateOne(
  { _id: ObjectId("123456789012345678901234") },
  { $set: { status: "IN_PROGRESS" } }
)
```

Après l’appel au dépôt, Spring renvoie le code HTTP 204 et le navigateur recharge la page. Si aucun filtre n’est actif, le compteur des nouvelles alertes diminue d’une unité. Le total et le nombre de faux positifs restent inchangés. Si le filtre `NEW` est actif, la ligne disparaît du tableau, car son statut est désormais `IN_PROGRESS`. Les résultats des modèles restent intacts.

## 6. Vérifications et préparation de la démonstration

| Vérification | Résultat |
| --- | --- |
| Compilation Maven | Réussie avec Java 21 pour une cible Java 17. |
| [Tests du contrôleur](cyber-dashboard/src/test/java/com/cyber/dashboard/AlertControllerTest.java) | Deux tests réussis couvrant le filtrage, le rendu HTML, la pagination et la validation des statuts. |
| [Test d’intégration](cyber-dashboard/src/test/java/com/cyber/dashboard/AlertIntegrationTest.java) | Réussi sur un serveur en mémoire compatible avec MongoDB. Le test vérifie les compteurs filtrés et confirme que seul le statut change. |
| Connexion à Atlas | Le tableau de bord a démarré localement. Lors du dernier essai, la négociation TLS a échoué avant l’authentification. La lecture et la modification des données Atlas depuis Spring restent à valider. |

### Marche à suivre pour une démonstration complète

1. Vérifier que l’adresse IP publique actuelle est autorisée dans Atlas et que le réseau permet la connexion TLS. La cause exacte du précédent échec reste à déterminer.
2. Confirmer que Python et Spring ciblent le même cluster. Adapter au poste utilisé les chemins Windows du fichier Parquet dans `producer.py` et de Hadoop dans `streaming_app.py`.
3. Démarrer Kafka, puis `streaming_app.py`, puis `producer.py`. Relever le nombre d’alertes insérées dans le journal du micro-lot et vérifier les champs d’un nouveau document dans Atlas.
4. Depuis le dossier `cyber-dashboard`, exécuter `.\mvnw.cmd spring-boot:run` avec un JDK compatible. Ouvrir [localhost:8080](http://localhost:8080/) et actualiser la page.
5. Choisir une alerte réservée au test et noter son identifiant. Modifier son statut dans l’interface, puis retrouver le même document dans Atlas. Vérifier que seul le champ `status` a changé.

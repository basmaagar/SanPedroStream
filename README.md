# SanPedro-Stream

Plateforme décisionnelle Kappa de surveillance du trafic maritime et de prédiction du temps d'attente au mouillage, ports de Los Angeles et Long Beach. Projet Processus Décisionnel Big Data, EMSI.

Les interfaces communes (tables, topics, buckets, règles v1) sont figées dans [docs/schemas.md](docs/schemas.md).

## Prérequis

- Docker et Docker Compose v2, 16 Go de RAM (24 ou 32 Go conseillés pour la démo), 60 Go de disque libres.
- Python 3.10 ou plus sur le poste pour les scripts locaux : `pip install -r requirements-dev.txt`.

## Arborescence

| Dossier | Contenu | Membre |
| --- | --- | --- |
| `ingestion/` | téléchargement et filtrage NOAA | 1 |
| `simulator/` | rejeu du flux AIS vers le dossier surveillé par Kafka Connect | 1 |
| `connectors/` | configuration SpoolDir et Debezium | 1 |
| `config/` | règles métier versionnées (`rules_v1.yml`) | tous |
| `zones/` | polygones GeoJSON et chargement dans PostgreSQL | 2 |
| `spark/jobs/` | jobs PySpark (`common.py` = session, Kafka, chemins) | 1, 2 |
| `great_expectations/` | suites de validation | 1 |
| `airflow/dags/` | DAG `sanpedro_pipeline` | 3 |
| `infra/` | images et scripts d'initialisation de la stack | 3 |
| `grafana/`, `prometheus/`, `superset/` | restitution | 3 |
| `tests/` | tests des scripts et de compatibilité des versions | tous |

## Jour 0 — téléchargement des données

Les fichiers NOAA 2021 sont des ZIP quotidiens `AIS_2021_MM_DD.zip` (environ 300 Mo chacun, soit environ 29 Go pour les 98 jours). Le script filtre chaque jour sur la boîte englobante, écrit un Parquet, puis supprime le ZIP. Il reprend où il s'est arrêté.

```bash
pip install -r requirements-dev.txt
python ingestion/download_noaa.py --days 2021-09-01:2021-09-07   # échantillon de développement d'abord
nohup python ingestion/download_noaa.py > download.log 2>&1 &    # puis tout, dans l'ordre de priorité
python ingestion/download_noaa.py --stats                         # volume mesuré et extrapolé
```

## Jour 1 — démarrer la stack

```bash
cp .env.example .env            # puis changer TOUTES les valeurs
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"   # -> AIRFLOW_FERNET_KEY
./scripts/init_dirs.sh          # dossiers du spool partagés avec Kafka Connect
docker compose --profile core build
docker compose --profile core up -d
docker compose ps               # les services *-init doivent finir en "exited (0)"
./scripts/register_connectors.sh
```

Si la construction de `kafka-connect` ne trouve pas le connecteur SpoolDir, télécharger le ZIP `jcustenborder-kafka-connect-spooldir-2.0.65.zip` depuis https://www.confluent.io/hub/jcustenborder/kafka-connect-spooldir, le poser dans `infra/connect/plugins/`, puis relancer le build.

### Interfaces (localhost uniquement)

| Service | URL |
| --- | --- |
| Airflow | http://localhost:8080 |
| Superset | http://localhost:8088 |
| Grafana | http://localhost:3000 |
| MLflow | http://localhost:5000 |
| MinIO (console) | http://localhost:9001 |
| Spark master | http://localhost:8081 |
| Kafka Connect (REST) | http://localhost:8083 |
| Prometheus | http://localhost:9090 |

### Test de bout en bout du jour 1

```bash
# 1. une heure de données dans ais.replay
python simulator/simulator.py --from 2021-09-01 --to 2021-09-01 --spool data/spool/replay/in --speed full
# 2. Kafka -> Delta (bucket gold) -> Hive Metastore
docker compose --profile tools run --rm spark-submit /app/spark/jobs/smoke_kafka_to_delta.py
# 3. lecture par le Thrift Server (celui de Superset)
docker compose exec thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 \
  -e "SELECT count(*) FROM gold_full.smoke_ais_v1"
# 4. Kafka refuse un client sans identité
./scripts/check_kafka_auth.sh
# 5. mémoire
docker stats --no-stream
```

### Point de contrôle du jour 1

- [ ] `docker compose --profile core up` démarre tous les services
- [ ] Un message AIS va du simulateur à une table Delta lisible par le Thrift Server
- [ ] Kafka refuse un client sans identité (sinon : Kafka sans authentification pour tout le projet, déclaré comme limite)
- [ ] La mémoire mesurée tient sous 16 Go
- [ ] Le volume extrapolé est connu (`download_noaa.py --stats`)

## Versions figées

| Composant | Version |
| --- | --- |
| Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) |
| Delta Lake | 3.2.1 |
| hadoop-aws / AWS SDK | 3.3.4 / 1.12.262 |
| Great Expectations | 1.6.4 (pandas 2.1.4) |
| Kafka | 3.8.1 (KRaft, SASL/SCRAM-SHA-512, ACL) |
| Debezium Connect | 2.7.3.Final + SpoolDir 2.0.65 |
| PostgreSQL | 16.6 |
| Hive Metastore | 3.1.3 |
| MinIO | RELEASE.2024-12-18T13-15-44Z |
| Airflow | 2.10.5 (LocalExecutor) |
| MLflow | 2.19.0 |
| Superset | 4.1.1 |
| Grafana / Prometheus | 11.4.0 / 3.1.0 |

`tests/test_ge_spark.py` vérifie que Great Expectations et Spark fonctionnent ensemble ; à lancer dans l'image Spark :

```bash
docker compose --profile tools run --rm --entrypoint python3 spark-submit /app/tests/test_ge_spark.py
```

## Sécurité

- `.env` n'est jamais versionné. Le sel de pseudonymisation `PSEUDO_SALT` est fixe pour tout le projet.
- Chaque service a sa propre identité Kafka, MinIO et PostgreSQL (voir `infra/kafka/init.sh`, `infra/minio/*.json`, `infra/postgres/01-init.sh`).
- Tous les ports sont publiés sur 127.0.0.1 uniquement. TLS n'est pas activé en local (limite déclarée).
- L'échantillon de données versionné ne contient aucun identifiant réel.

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

## Installation complète sur une nouvelle machine

Après le démarrage de la stack (section « Jour 1 » : `.env`, build, `up`, connecteurs) et le chargement des
zones (`python zones/load_zones.py --prune`), un seul script construit tout le reste : historique complet
(full v3), modèle, prédictions, espace demo, tableaux Superset et contrôles. Compter plusieurs heures ;
chaque étape réussie est notée dans `logs/` et n'est pas refaite si on relance le script.

```powershell
.\scripts\bootstrap.ps1                 # toutes les étapes restantes, journal dans logs\bootstrap.log
.\scripts\bootstrap.ps1 -Only train     # une seule étape
.\scripts\demo_live.ps1 -Version v1     # ensuite : démonstration en direct sur l'espace demo
```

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

Sous Windows (PowerShell), à la place des deux scripts `.sh` :

```powershell
foreach ($s in "replay","demo") { foreach ($d in "in","finished","error") { New-Item -ItemType Directory -Force "data\spool\$s\$d" | Out-Null } }
Get-ChildItem connectors\*.json | ForEach-Object {
  $c = Get-Content $_ -Raw | ConvertFrom-Json
  Invoke-RestMethod -Method Put -Uri "http://localhost:8083/connectors/$($c.name)/config" -ContentType "application/json" -Body ($c.config | ConvertTo-Json -Depth 5) | Out-Null
  "registered $($c.name)"
}
```

`AIRFLOW_FERNET_KEY` et `HOST_PROJECT_DIR` doivent être remplis dans `.env`, même pour un essai avec les autres valeurs par défaut.
Les graphiques de prédiction de Superset restent vides tant qu'aucun modèle n'a été entraîné (`train.py`, plusieurs semaines de données).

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

## Jour 2 — ingestion Bronze/Silver (service `ingest`)

`spark/jobs/ingest.py` : Kafka → `bronze_ais_raw` / `bronze_port_cdc` → `silver_ais_clean`, `quarantine_ais`, `silver_zones`.
Chaque micro-batch est validé par Great Expectations (règles dans `great_expectations/quality_rules.yml`,
résultats dans la table PostgreSQL `ops.quality_runs`), les lignes invalides vont en quarantaine avec la règle violée,
les doublons sont éliminés par MERGE sur (mmsi_hash, event_time), les identifiants sont pseudonymisés (SHA-256 salé)
et la correspondance hachage → identifiant est écrite dans la base `idmap`.

```powershell
# mode batch (tout ce qui est dans Kafka, puis s'arrête)
docker compose --profile tools run --rm spark-submit /app/spark/jobs/ingest.py --space full --version v1 --mode batch
# mode continu (service de streaming, micro-batchs de 10 s)
$env:SPACE="full"; $env:VERSION="v1"
docker compose -f streaming.yml -p sanpedro-full-v1 up -d ingest
docker compose -f streaming.yml -p sanpedro-full-v1 logs -f ingest
```

Tests sans Docker : `python tests/test_ingest_logic.py` (Spark local + Great Expectations).

## Jour 2 — Gold (zones, épisodes d'attente, cube) et pipeline Airflow

**Zones** (`zones/zones.geojson`) : mouillages commerciaux B à G aux coordonnées officielles (33 CFR 110.214),
zones des terminaux de Los Angeles et Long Beach **approximatives**, et la zone d'attente au large (reste de la boîte).
Vérifier les zones des terminaux sur les vraies données :

```powershell
python zones/calibrate_zones.py --days 2021-09-01:2021-09-07     # -> zones/calibration_harbor.png
$env:PORT_REF_PASSWORD = "..."                                     # valeur du .env
python zones/load_zones.py --prune                                 # charge les zones, supprime les exemples
```

**Gold** (`spark/jobs/gold.py`, logique dans `spark/jobs/gold_logic.py`, règles dans `config/rules_v1.yml`) :

```powershell
docker compose --profile tools run --rm spark-submit /app/spark/jobs/ingest.py --space full --version v2 --mode batch
docker compose --profile tools run --rm spark-submit /app/spark/jobs/gold.py --space full --version v2 --mode batch
```

**Pipeline Airflow** `sanpedro_pipeline` (mode batch) : `preflight → ingest → gold → quality_gate`.
Chaque tâche Spark lance un conteneur éphémère de l'image Spark via le proxy Docker restreint (`docker-proxy`).
`HOST_PROJECT_DIR` (chemin du projet sur la machine) doit être renseigné dans `.env`.

**MLflow** : `python scripts/init_mlflow.py` crée l'expérience `waiting_time_gbt` et le modèle `waiting_time_model`.

Tests sans Docker : `python tests/test_gold_logic.py` (machine à états), `python tests/test_gold_spark.py` (Spark local, Java 17).

## Jour 3 — historique complet, rejeu Kappa v3, modèle

### Historique dans Kafka puis Silver
```powershell
python simulator/simulator.py --from 2021-08-25 --to 2021-11-30 --spool data/spool/replay/in --speed full
$env:SPACE="full"; $env:VERSION="v3"; $env:RULES="rules_v2.yml"
docker compose -f streaming.yml -p sanpedro-full-v3 up -d ingest     # micro-lots de 500 000 messages
```
L'ingestion a fini quand un lot `[silver]` contient moins de 500 000 lignes.

### Gold : chargement de l'historique (`backfill`)
L'automate des épisodes ignore un message plus ancien que le dernier vu pour un navire. Rejoué
dans l'ordre des fichiers Kafka, l'historique mélangerait les jours : le mode `backfill` traite donc
Silver par lots de 7 jours consécutifs, dans l'ordre des dates, puis le flux reprend la suite.
```powershell
docker compose -f streaming.yml -p sanpedro-full-v3 stop ingest
docker compose -f streaming.yml -p sanpedro-full-v3 up -d gold-backfill   # reprend où il s'est arrêté
```

### Règles v2 et rejeu Kappa
Constat sur v2 (règles v1) : 917 épisodes abandonnés sur 1 447, dont 533 suivis d'un nouvel épisode
du même navire dans les 48 h (navires qui dérivent au large ou sortent de la zone puis reviennent).
`config/rules_v2.yml` porte le transit et le silence tolérés à 48 h ; la version v3 de l'espace
`full` est recalculée depuis l'offset 0 de Kafka avec ces règles, v2 reste consultable.

### Modèle : 3 algorithmes comparés dans MLflow
```powershell
docker compose --profile tools run --rm spark-local /app/spark/jobs/train.py --space full --version v3 --rules /app/config/rules_v2.yml
```
- une ligne d'entraînement toutes les 2 h d'attente de chaque épisode `berthed` ; cible : heures
  restantes avant l'accostage ; variables : `spark/jobs/features.py` ;
- sélection : fenêtre glissante sur octobre (2 plis, chacun entraîné sur tout le passé), puis
  ré-entraînement sur septembre + octobre et un seul score sur le test (1er–15 novembre) ;
- runs MLflow (expérience `waiting_time`) : `median_reference`, `linear_regression`,
  `random_forest`, `gbt`, chacun avec ses 2 configurations en runs imbriqués ;
- le meilleur (MAE de validation) est enregistré comme `waiting_time_model` avec l'alias
  `@reference` ; le service `gold` le charge et écrit `gold_wait_predictions` (temps restant prédit
  de chaque navire en attente, à chaque micro-lot).

Dans Airflow : paramètre `train: true` du DAG `sanpedro_pipeline`.

### Démonstration, Superset et Grafana
- espace `demo` (amorçage puis journée du 8 novembre 2021 à ×60) : `docs/demo.md` ;
- Superset : `python scripts/superset_setup.py --space demo --version v1` (et `--space full --version v3`)
  crée la connexion au Thrift Server, les jeux de données et le tableau « Congestion portuaire » ;
- Grafana : tableau « SanPedro-Stream — supervision du pipeline » et 3 alertes (job arrêté, retard
  Spark, taux de rejet), provisionnés au démarrage (`grafana/provisioning/`, tableau généré par
  `python grafana/build_dashboard.py`).

## Jour 4 — sécurité, preuve Kappa, mesures

### Sécurité

Le script de contrôle vise un espace et une version précis (par défaut full v3) : `.\scripts\check_security.ps1 -Space full -Version v1`.
1. Ajouter au `.env` (valeurs à choisir, sans `#`, `$`, espace ni guillemet) :
   `THRIFT_SUPERSET_PASSWORD`, `THRIFT_OPERATOR_PASSWORD`, `SUPERSET_ANALYST_PASSWORD`,
   `SUPERSET_OPERATOR_PASSWORD` (voir `.env.example`).
2. Thrift Server avec connexion obligatoire (`infra/thrift/`) :
   `docker compose --profile core up -d --force-recreate thrift`, puis
   `python scripts/superset_setup.py --space demo --version v1` (et `full v3`) pour enregistrer le
   mot de passe dans la connexion Superset. beeline : `-n operator -p <THRIFT_OPERATOR_PASSWORD>`.
3. Rôles Superset : `.\scripts\superset_roles.ps1` — `Analyste` (jeux agrégés seulement, pas de
   SQL Lab, utilisateur `analyste`) et `Operateur` (tous les jeux + SQL Lab, utilisateur `operateur`).
4. Contrôles : `.\scripts\check_security.ps1 -Space full -Version v3` (Thrift, ACL Kafka, RGPD).

### Preuve Kappa (espace demo)
`.\scripts\kappa_replay.ps1 -Space demo -Old v1 -New v2 -Rules rules_v3.yml` :
Bronze + Silver de `demo/v2` relus depuis l'offset 0 de `ais.demo` (mode batch), Gold recalculé avec
`config/rules_v3.yml` (seuil d'arrêt 1,0 -> 1,5 nœud, seul changement), comparaison v1 / v2
(comptages, doublons, épisodes par état), puis bascule des vues stables `gold_demo.<table>` vers v2
(`spark/jobs/switch_views.py`). Chaque étape est chronométrée (`logs/kappa_demo_v2.log`).
Retour arrière : `-SwitchOnly -New v1`. Tableau Superset sur les vues :
`python scripts/superset_setup.py --space demo --version current`.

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
| MinIO (fork Pigsty Silo) | pgsty/silo, pgsty/mc |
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

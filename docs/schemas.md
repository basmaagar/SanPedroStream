# Interfaces figées — SanPedro-Stream

Ce fichier est la référence commune du trinôme. Toute modification passe par une PR relue par les deux autres membres.

## 1. Données source (NOAA Marine Cadastre, 2021)

- Fichiers quotidiens `AIS_2021_MM_DD.zip` (un CSV par jour), https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/
- Environ 300 Mo par fichier ; 98 jours (25 août au 30 novembre 2021) ≈ 29 Go à télécharger.
- Colonnes : `MMSI, BaseDateTime, LAT, LON, SOG, COG, Heading, VesselName, IMO, CallSign, VesselType, Status, Length, Width, Draft, Cargo, TransceiverClass`
- `BaseDateTime` est en UTC, format `YYYY-MM-DDTHH:MM:SS`.
- Boîte englobante retenue : lat. 33,3 à 34,0 ; long. −118,7 à −117,7.

Après filtrage, chaque jour est écrit en `data/parquet/date=YYYY-MM-DD/part.parquet`, colonnes et noms d'origine conservés.

## 2. Topics Kafka

| Topic | Producteur | Partitions | Rétention | Clé |
| --- | --- | --- | --- | --- |
| `ais.replay` | Kafka Connect SpoolDir | 3 | illimitée pendant le projet, lz4 | MMSI |
| `ais.demo` | Kafka Connect SpoolDir | 3 | illimitée pendant le projet, lz4 | MMSI |
| `port.zones.cdc` | Debezium (PostgreSQL `port_ref`) | 1 | compactée | id de zone |

Valeur des messages AIS : JSON, une ligne CSV source = un message, champs aux noms d'origine (chaînes).

## 3. Stockage

- Buckets MinIO : `bronze`, `silver`, `gold`, plus `mlflow` (artefacts) et `checkpoints`.
- Chemin d'une table : `s3a://<couche>/<espace>/<version>/<table>` avec `espace ∈ {full, demo}`, `version ∈ {v1, v2, …}`.
- Checkpoints : `s3a://checkpoints/<espace>/<version>/<requête>`.
- Bases du Hive Metastore : `bronze_<espace>`, `silver_<espace>`, `gold_<espace>` (tables versionnées `<table>_<version>`) ; vues actives dans `serving_<espace>` (`<table>` → version active). Le Thrift Server n'expose que `serving_*` et `gold_*`.

## 4. Tables

### Bronze

`bronze_ais_raw` — partition `ingest_date`

| Colonne | Type | Note |
| --- | --- | --- |
| value | string | message Kafka brut (JSON) |
| kafka_key | string | |
| source_topic | string | |
| kafka_partition | int | |
| kafka_offset | bigint | |
| kafka_timestamp | timestamp | |
| ingestion_timestamp | timestamp | heure d'écriture en Bronze |
| ingest_date | date | |

`bronze_port_cdc` : mêmes colonnes techniques, `value` = enveloppe Debezium.

### Silver

`silver_ais_clean` — partition `event_date`

| Colonne | Type | Note |
| --- | --- | --- |
| mmsi_hash | string | SHA-256 salé de MMSI |
| imo_hash | string | nullable |
| name_hash | string | nullable |
| callsign_hash | string | nullable |
| event_time | timestamp | BaseDateTime, UTC |
| lat, lon | double | |
| sog, cog | double | sentinelles (102,3 ; 360) → null |
| heading | int | 511 → null |
| vessel_type | int | |
| status | int | |
| length, width, draft | double | |
| cargo | int | |
| transceiver_class | string | |
| ingestion_timestamp | timestamp | repris de Bronze |
| event_date | date | |

`quarantine_ais` : colonnes brutes de Bronze + `failed_rules` (array<string>) + `quarantined_at` (timestamp).

`silver_zones` : `zone_id` string, `zone_type` string (`waiting_area`, `anchorage`, `berth`), `name` string, `terminal` string, `capacity` int, `berth_state` string (`open`, `closed`, `reduced`), `geometry_wkt` string, `min_lat`, `max_lat`, `min_lon`, `max_lon` double, `valid_from` timestamp, `cdc_op` string.

### Gold

`gold_waiting_episodes` — une ligne par épisode

| Colonne | Type | Note |
| --- | --- | --- |
| episode_id | string | mmsi_hash + heure d'ouverture |
| mmsi_hash | string | |
| vessel_type | int | |
| length, width, draft | double | à l'ouverture |
| zone_id | string | zone d'attente d'ouverture |
| state | string | `waiting`, `in_transit`, `berthed`, `abandoned` |
| wait_start | timestamp | |
| transit_start | timestamp | nullable |
| berth_time | timestamp | nullable |
| berth_zone_id | string | nullable |
| last_seen | timestamp | |
| wait_hours | double | berth_time − wait_start si accosté |

`gold_congestion_hourly` : `hour_utc` timestamp, `zone_id`, `vessel_type_group` string (null = total du CUBE), `vessels_waiting` int, `capacity_available` int, `occupancy_pct` double, `avg_dwell_hours` double, `arrivals` int, `berthings` int.

`gold_vessel_features` : `mmsi_hash`, `episode_id`, `feature_hour` timestamp, toutes les variables de `build_features`, `label_remaining_hours` double (nullable hors entraînement).

`gold_predictions` : `mmsi_hash`, `episode_id`, `predicted_at` timestamp, `event_time` timestamp, `hours_waited` double, `predicted_remaining_hours` double, `model_alias` string, `model_version` string.

### Technique (PostgreSQL, base `ops`)

`stream_progress` : `job` text, `space` text, `version` text, `query` text, `batch_id` bigint, `batch_time` timestamptz, `input_rows_per_sec` double, `avg_offsets_behind` double, `max_offsets_behind` double, `recorded_at` timestamptz.

`active_jobs` : vue sur `stream_progress` ; un job sans signal depuis 2 minutes est considéré comme mort.

## 5. Règles métier v1

| Règle | Valeur v1 |
| --- | --- |
| Navires concernés | VesselType 70 à 89 |
| Attente | dans une zone d'attente ou un mouillage, SOG < 1,0 nœud pendant plus de 1 heure |
| Transit | sortie de la zone d'attente → état `in_transit` |
| Accostage | entrée dans un polygone `berth` moins de 6 heures après la sortie |
| Abandon | sortie de la zone d'étude, ou pas de poste dans les 6 heures, ou pas de message pendant 6 heures |
| Ouverture d'épisodes | du 25 août au 15 novembre 2021 |
| Période des indicateurs | 1er septembre au 15 novembre 2021 |
| Watermark | 2 minutes sur `event_time` |

Les règles sont lues depuis `config/rules_v1.yml` ; une version v2 = un nouveau fichier.

## 6. Alias MLflow

Modèle `waiting_time_model`, alias `reference` (figé, entraîné jusqu'au 31 octobre), `staging`, `production`. Expérience `waiting_time_gbt`.

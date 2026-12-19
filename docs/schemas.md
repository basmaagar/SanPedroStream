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

Valeur des messages AIS : JSON, un message par ligne des fichiers JSON Lines du simulateur, champs aux noms d'origine, toutes les valeurs en chaînes (vide = null). Connecteur : SpoolDirJsonSourceConnector (schéma fixe : 17 champs texte, MMSI obligatoire), clé = MMSI.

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

`gold_vessel_positions` — positions des cargos et pétroliers (VesselType 70 à 89) avec leur zone — partition `event_date`

`mmsi_hash`, `event_time`, `lat`, `lon`, `sog`, `cog`, `heading`, `vessel_type`, `vessel_type_group` (`cargo` 70-79, `tanker` 80-89), `length`, `width`, `draft`, `zone_id`, `zone_type`, `event_date`.
Zone attribuée par point-dans-polygone vectorisé (shapely), priorité `berth` > `anchorage` > `waiting_area`.

`gold_waiting_episodes` — une ligne par épisode (MERGE sur `episode_id`)

| Colonne | Type | Note |
| --- | --- | --- |
| episode_id | string | 16 premiers caractères de mmsi_hash + début de l'attente |
| mmsi_hash | string | |
| vessel_type, vessel_type_group | int, string | à l'ouverture |
| length, width, draft | double | à l'ouverture |
| zone_id | string | zone d'attente d'ouverture |
| state | string | `waiting`, `in_transit`, `berthed`, `abandoned` |
| wait_start | timestamp | début de l'arrêt (vitesse < seuil) qui a ouvert l'épisode |
| transit_start | timestamp | nullable |
| berth_time | timestamp | début de l'arrêt dans le poste, nullable |
| berth_zone_id | string | nullable |
| last_seen | timestamp | dernier message traité pour l'épisode |
| wait_hours | double | berth_time − wait_start si `berthed` (cible du modèle) |

`gold_vessel_state` — état de la machine à états par navire entre deux micro-batchs (technique) :
`mmsi_hash`, `last_seen`, `stat_since`, `stat_zone`, `berth_since`, `berth_zone`, `ep_id`, `ep_last_seen`, `ep_json`.

`gold_congestion_hourly` — `GROUP BY hour_utc, CUBE(zone_id, vessel_type_group)` ; la valeur `ALL` désigne le sous-total.

| Colonne | Type | Note |
| --- | --- | --- |
| hour_utc | timestamp | heure (UTC) |
| zone_id | string | zone ou `ALL` |
| vessel_type_group | string | `cargo`, `tanker` ou `ALL` |
| vessels_present | bigint | navires distincts vus dans la zone pendant l'heure |
| vessels_waiting | bigint | dont navires en épisode d'attente, dans une zone d'attente |
| capacity_available | bigint | capacité de la zone (poste fermé = 0, réduit = moitié) ; `ALL` = somme |
| occupancy_pct | double | vessels_present / capacity_available × 100 |
| arrivals | bigint | épisodes ouverts dans l'heure (zone d'ouverture) |
| berthings | bigint | accostages dans l'heure (zone du poste) |
| avg_dwell_hours | double | attente moyenne des navires accostés dans l'heure |

`gold_wait_predictions` — dernière prédiction pour chaque épisode ouvert (`waiting`, `in_transit`), écrite à chaque micro-lot par le service `gold` avec le modèle `waiting_time_model@reference` (MERGE sur `episode_id`). La ligne reste après la fermeture de l'épisode : comparaison prédit / réel.

| Colonne | Type | Note |
| --- | --- | --- |
| episode_id | string | clé |
| mmsi_hash, zone_id, vessel_type_group, state, wait_start | | copiés de l'épisode au moment du score |
| scored_at | timestamp | heure des données (dernier message du micro-lot) |
| elapsed_h | double | attente déjà écoulée |
| predicted_remaining_h | double | heures restantes prédites (≥ 0) |
| predicted_berth_time | timestamp | scored_at + predicted_remaining_h |
| model_version | string | version du modèle enregistré |

Recalculé à chaque micro-batch pour les heures touchées (`replaceWhere` sur la plage d'heures), limité à la période des indicateurs.

`gold_vessel_features`, `gold_predictions` : jour 3 (modèle).

### Technique (PostgreSQL, base `ops`)

`stream_progress` : `job` text, `space` text, `version` text, `query` text, `batch_id` bigint, `batch_time` timestamptz, `input_rows_per_sec` double, `avg_offsets_behind` double, `max_offsets_behind` double, `recorded_at` timestamptz.

`active_jobs` : vue sur `stream_progress` ; un job sans signal depuis 2 minutes est considéré comme mort.

## 5. Règles métier v1

| Règle | Valeur v1 |
| --- | --- |
| Navires concernés | VesselType 70 à 89 (cargo 70-79, tanker 80-89) |
| Attente | dans une zone d'attente ou un mouillage, SOG < 1,0 nœud pendant plus de 1 heure |
| Transit | un navire en attente qui se déplace à 3 nœuds ou plus ; retour en attente s'il s'arrête de nouveau dans une zone d'attente |
| Accostage | arrêt (SOG < 1,0) d'au moins 30 minutes dans un polygone `berth` ; plus de 6 heures de transit sans accostage = abandon |
| Abandon | sortie de la zone d'étude, ou pas de poste dans les 6 heures, ou pas de message pendant 6 heures |
| Ouverture d'épisodes | du 25 août au 15 novembre 2021 |
| Période des indicateurs | 1er septembre au 15 novembre 2021 |
| Watermark | 2 minutes sur `event_time` |

Les règles sont lues depuis `config/rules_v1.yml` ; une version v2 = un nouveau fichier.

## 6. Alias MLflow

Modèle `waiting_time_model`, alias `reference` (figé, entraîné jusqu'au 31 octobre), `staging`, `production`. Expérience `waiting_time_gbt`.
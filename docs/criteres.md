# Critères d'acceptation — valeurs mesurées

Machine de mesure : PC Windows 11, 16 Go de RAM (WSL2 limité à 12 Go, 4 processeurs), Docker Desktop,
toute la pile sur une seule machine. Données : NOAA AIS 2021, zone de Los Angeles / Long Beach.

| # | Critère | Cible | Mesure | Statut | Preuve |
|---|---|---|---|---|---|
| 1 | Chaîne de bout en bout | runs Airflow en succès, modes batch et continu | mode batch : DAG `sanpedro_pipeline` (preflight → bronze → silver → gold → quality_gate → train / kappa_check → switch_views) en succès, dernier run du 17/12 en **25 min 40 s** (8 275 649 messages, 18 micro-lots validés, 15 279 lignes en quarantaine) ; mode continu par les services `ingest` et `gold` de `streaming.yml` (Airflow ne pilote pas le mode continu) | atteint (batch), partiel (continu) | `docs/captures/airflow_kappa_demo_v3.png`, `docs/captures/airflow_kappa_demo_v3_2026-12-17.txt` |
| 2 | Latence | < 60 s du fichier du simulateur à Gold | simulateur à ×60 pendant 12 min : **135 à 167 s** au moment où un lot Gold arrive, médiane des 12 mesures **289 s**, pire cas 486 s (attente du lot suivant comprise) | non atteint | `docs/captures/mesures_live_2026-12-17.txt` |
| 3 | Qualité | 100 % des micro-lots validés, rejets tracés | chaque micro-lot est validé par la suite `ais_silver_entry` (Great Expectations) ; un lot contenant des lignes invalides est signalé `success=False` et ces lignes partent dans `quarantine_ais` avec la règle violée ; taux de rejet 0,00 % à 0,25 % par lot, aucun lot au-dessus du seuil de 5 % | atteint | Grafana « Taux de rejet », `ops.quality_runs` |
| 4 | Preuve Kappa | rejeu v2 < 2 min, sans doublon | 1er rejeu (script, v1 → v2, règles v3) : **22,2 min**, 0 doublon, vues basculées ; 2e rejeu piloté par Airflow (v2 → v3, mêmes règles) : Bronze 3 min 35, Silver 13 min 25, Gold 6 min 09, soit **23,2 min**, contrôle 1 min 48, bascule 30 s ; **0 doublon** ; toutes les tables Bronze, Silver et Gold identiques ligne pour ligne (mêmes épisodes : 111 accostés, 119,1 h en moyenne), seules les prédictions diffèrent (162 / 153, rythme des micro-lots) | partiel (durée) | `docs/captures/kappa_demo_v2_2026-12-17.txt`, `docs/captures/airflow_kappa_demo_v3_2026-12-17.txt` |
| 5 | CDC | fermeture d'un poste visible dans Gold < 1 min | `BERTH_LB` fermé dans PostgreSQL → `capacity_available = 0` dans `gold_congestion_hourly` après **389 s** (Debezium → Kafka → `silver_port_zones` → recalcul du cube au lot Gold suivant) ; réouverture propagée de la même façon | non atteint (fonctionnel, trop lent) | `docs/captures/mesures_live_2026-12-17.txt` |
| 6 | Modèle | MAE inférieure à la référence naïve ; prédictions à chaque micro-lot | validation (octobre) : forêt aléatoire **123,6 h** contre médiane 146,2 h (−15 %) ; test (1–15 novembre) : 119,0 h contre **113,4 h**, non atteint ; prédictions dans `gold_wait_predictions`, rafraîchies toutes les 30 min de temps des navires | partiel | MLflow `waiting_time`, `docs/captures/mlflow_*` |
| 7 | RGPD | aucun identifiant en clair ; Thrift sans accès à Bronze et Silver | **32 / 32 contrôles réussis** (Thrift, ACL Kafka, 20 contrôles RGPD sur 8 tables) | atteint | `docs/captures/controles_securite_2026-12-17.txt` |
| 8 | Ressources | profil core < 16 Go | somme de tous les conteneurs (core + 2 flux) : **8,8 Gio** au repos, **pic 10,1 Gio** sous charge ×60 | atteint | `docs/captures/mesures_live_2026-12-17.txt` |
| 9 | Reproductibilité | déploiement sur une machine vierge avec le README | test le 18/12 sur un autre PC Windows (Docker Desktop, WSL2), à partir de la copie du projet avec un `.env` neuf : construction des images **14 min** (828 s), chaîne complète sur le 1er octobre 2021 en **environ 5 min** (260 875 messages, 85 épisodes, tableau Superset affiché), **32 / 32 contrôles de sécurité réussis** ; reconstruction complète ensuite par `scripts/bootstrap.ps1` en 1 h 40 environ (98 jours, modèle, espace demo, tableaux) avec exactement les mêmes épisodes que sur le poste principal (644 accostés, 339 abandonnés, 25 ouverts, 197,2 h), environ 4 Go de mémoire au repos ; défauts relevés : deux scripts `.sh` sans équivalent PowerShell, paramètre de version absent de la commande de sécurité, graphiques de prédiction vides sans modèle entraîné | atteint | `docs/captures/reproductibilite_superset_full_v1.png` |

## Limites constatées (pour le rapport)

- **Déterminisme** : le rejeu v2 → v3 avec les mêmes règles redonne exactement les mêmes tables ;
  seules les prédictions diffèrent, car elles sont calculées toutes les 30 min de temps des navires
  au fil des micro-lots, et la v2 avait reçu les jours du 11 et 12 novembre en direct.

- **Durée du rejeu** : environ 6 000 messages/s sur ce PC ; le rejeu complet de l'espace demo
  (17 jours) prend 22 min. Une démonstration en direct sous 2 min demande un topic de démo
  d'environ 12 heures.
- **Latence et CDC** : chaque micro-lot paie un coût fixe (plusieurs écritures Delta, modèle) ;
  sous charge ×60, un lot Silver prend 40 à 77 s et un lot Gold 60 à 70 s (épisodes 20 s, cube 13 s,
  prédictions 18 s), sur un PC partagé par une quinzaine de conteneurs. La latence est donc au minimum
  la somme d'un lot Silver et d'un lot Gold (environ 2,5 min), plus l'attente du lot suivant.
  Le CDC suit le même chemin : la fermeture n'apparaît qu'au recalcul du cube par le lot Gold suivant.
  Pistes : cluster à plusieurs nœuds, prédictions et balayage hors du chemin critique, cube
  incrémental limité à l'heure courante, déclencheur Gold plus court.
- **Modèle** : biais de survie de la période de test (seuls les navires accostés avant le 30 novembre
  y figurent) et changement du système de file d'attente des ports à la mi-novembre 2021.
- **Zones** : bassins portuaires tracés à environ 300 m ; quelques navires au mouillage débordent de
  l'anchorage B sur la zone de postes de Long Beach.
- **Données** : quelques heures sans positions dans les fichiers NOAA (creux d'une heure dans les
  courbes de file d'attente et d'occupation).
- **Rôle Analyste** : refus d'accès affiché par Superset comme « Unexpected error » sur le graphique
  par navire (le détail indique l'accès refusé au jeu de données).

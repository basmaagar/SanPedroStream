# Démonstration en direct — espace `demo`

L'espace `demo` est un second lakehouse (`lakehouse/demo/<version>`), alimenté par son propre topic
`ais.demo`. On peut le rejouer, le casser ou le supprimer sans toucher à l'espace `full`.

Journée de démonstration : **8 novembre 2021** (période de test du modèle, dans la période des KPI).

## 1. Amorçage (une fois, ~20 min)

Les navires présents le 8 novembre attendent parfois depuis deux semaines : on charge d'abord les
14 jours précédents à pleine vitesse, pour que les épisodes, la file et le cube soient déjà justes
quand la journée commence.

```powershell
$env:SPACE="demo"; $env:VERSION="v1"; $env:RULES="rules_v2.yml"
docker compose -f streaming.yml -p sanpedro-full-v3 stop ingest gold      # libérer la mémoire
python simulator/simulator.py --from 2021-10-25 --to 2021-11-07 --spool data/spool/demo/in --speed full
docker compose -f streaming.yml -p sanpedro-demo-v1 up -d ingest
```
Attendre que le dossier `data/spool/demo/in` soit vide et qu'un lot `[silver]` contienne moins de
500 000 lignes, puis :
```powershell
docker compose -f streaming.yml -p sanpedro-demo-v1 up -d gold-backfill   # ~5 min, ordre des dates
```

## 2. Pendant la démonstration

Le flux reprend toujours à la seconde qui suit la dernière position présente dans Gold : une répétition
interrompue par Ctrl+C ne gaspille ni ne rejoue aucune heure de données, et la relance continue au même point.

```powershell
.\scripts\demo_live.ps1 -CheckOnly        # combien de minutes de direct il reste
.\scripts\demo_live.ps1                   # demo v3, x30, jusqu'à la fin du 15 novembre
```
À ×30, une minute de démonstration couvre une demi-heure de temps des navires. Après le 15 novembre, la
file d'attente a été déplacée à 50 milles au large, hors de portée des récepteurs : les courbes
d'attente retombent. Garder au moins 30 minutes de direct pour la soutenance (le script prévient).
Le tableau Superset se rafraîchit seul toutes les minutes.

À montrer :
- Grafana (http://localhost:3000, tableau « SanPedro-Stream — supervision du pipeline », espace `demo`) :
  débit Kafka, débit et retard Spark, jobs vivants ;
- Superset (http://localhost:8088, tableau « Congestion portuaire — demo v1 ») : file d'attente par
  zone, occupation des postes, attente restante prédite de chaque navire en attente ;
- qualité : dans une autre fenêtre, injecter les trois lignes corrompues
  ```powershell
  python simulator/simulator.py --spool data/spool/demo/in --inject-bad --bad-time 2021-11-08T12:00:00
  ```
  puis les montrer dans `silver_demo.quarantine_ais_v1` (motif de rejet) et le taux de rejet dans Grafana ;
- CDC : fermer un poste dans PostgreSQL et voir l'occupation remonter dans le cube Gold.

## 3. Remettre l'espace à zéro

Les tables et les checkpoints de l'espace `demo` sont jetables : un nouveau numéro de version
(`$env:VERSION="v2"`) repart de l'offset 0 de `ais.demo` dans des tables neuves (preuve Kappa, jour 4).

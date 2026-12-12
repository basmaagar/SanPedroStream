# Zones (référentiel portuaire)

`zones.geojson` est tracé à la main (membre 2, jour 1) à partir des cartes marines de la baie de San Pedro :
zones d'attente, mouillages et postes à quai de Los Angeles et Long Beach.

`zones.example.geojson` montre seulement le format attendu. **Ses deux polygones sont fictifs** : ne pas les utiliser comme données.

```bash
python zones/load_zones.py --file zones/zones.example.geojson --dry-run   # vérifier le format
python zones/load_zones.py --dry-run                                     # valider le vrai fichier
PORT_REF_PASSWORD=... python zones/load_zones.py                         # charger dans PostgreSQL
```

Pour la démo CDC (fermeture d'un poste) :

```sql
UPDATE zones SET berth_state = 'closed' WHERE zone_id = '<poste>';
```

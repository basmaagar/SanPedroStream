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

## Jour 3 : zones refaites (`build_zones.py`)
Constat sur full/v3 : avec deux rectangles de terminaux approximatifs, un navire à quai hors
rectangle (Pier J, Long Beach Est, postes pétroliers et vraquiers) était arrêté dans
WAIT_OFFSHORE, qui couvrait toute la boîte : son temps à quai comptait comme de l'attente.
Nouvelle carte : mouillages officiels B à G inchangés ; une zone de postes par port (bassin
intérieur, derrière les digues, mouillages retirés) ; WAIT_OFFSHORE = la boîte moins ces deux
zones. Aucun chevauchement avec une zone de postes. Régénérer : `python zones/build_zones.py`.

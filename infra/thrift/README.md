# Connexion au Thrift Server (Spark SQL)

`hive.server2.authentication=CUSTOM` avec `ma.emsi.sanpedro.EnvPasswdAuthenticator` : un utilisateur
existe quand le conteneur `thrift` reçoit `THRIFT_USER_<NOM>=<mot de passe>` (variables du `.env`,
voir `docker-compose.yml`). Comparaison en temps constant, aucun fichier d'utilisateurs.

Utilisateurs : `superset` (connexion Superset) et `operator` (beeline, requêtes d'exploitation).
L'identité MinIO du Thrift Server reste en lecture seule sur Gold : même authentifié, personne ne
lit Bronze ni Silver par ce chemin.

Recompiler le jar (JDK 17, jars de PySpark 3.5.3) :
```
J=.../site-packages/pyspark/jars
javac --release 17 -cp "$J/spark-hive-thriftserver_2.12-3.5.3.jar:$J/hive-service-rpc-3.1.3.jar" \
      -d out src/ma/emsi/sanpedro/EnvPasswdAuthenticator.java
jar cf sanpedro-thrift-auth.jar -C out .
```

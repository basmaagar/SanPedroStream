# Stage 1: fetch and unpack the SpoolDir connector (jcustenborder, Apache 2.0).
# If infra/connect/plugins/ holds jcustenborder-kafka-connect-spooldir-*.zip (downloaded by hand
# from https://www.confluent.io/hub/jcustenborder/kafka-connect-spooldir), it is used as is.
# Otherwise the archive URL is read from the Confluent Hub API.
FROM python:3.11-slim AS spooldir
ARG SPOOLDIR_VERSION=2.0.65
COPY plugins/ /plugins/
RUN python - <<'EOF'
import glob, json, os, shutil, urllib.request, zipfile
v = os.environ.get("SPOOLDIR_VERSION", "2.0.65")
zips = glob.glob("/plugins/jcustenborder-kafka-connect-spooldir-*.zip")
if not zips:
    api = f"https://api.hub.confluent.io/api/plugins/jcustenborder/kafka-connect-spooldir/versions/{v}"
    url = json.load(urllib.request.urlopen(api))["archive"]["url"]
    path = f"/plugins/spooldir-{v}.zip"
    urllib.request.urlretrieve(url, path)
    zips = [path]
with zipfile.ZipFile(zips[0]) as z:
    z.extractall("/tmp/spooldir")
os.makedirs("/out", exist_ok=True)
for jar in glob.glob("/tmp/spooldir/*/lib/*.jar"):
    shutil.copy(jar, "/out/")
assert glob.glob("/out/kafka-connect-spooldir-*.jar"), "SpoolDir jar not found in the archive"
EOF

# Stage 2: Debezium Connect + SpoolDir
FROM quay.io/debezium/connect:2.7.3.Final
COPY --from=spooldir --chown=kafka:kafka /out/ /kafka/connect/spooldir/
# The Confluent Hub archive does not ship Guava (Confluent Platform provides it): add it to the plugin
ADD --chown=kafka:kafka --chmod=644 https://repo1.maven.org/maven2/com/google/guava/guava/32.1.3-jre/guava-32.1.3-jre.jar /kafka/connect/spooldir/
ADD --chown=kafka:kafka --chmod=644 https://repo1.maven.org/maven2/com/google/guava/failureaccess/1.0.1/failureaccess-1.0.1.jar /kafka/connect/spooldir/
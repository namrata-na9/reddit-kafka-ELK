#!/usr/bin/env bash
# Start Kafka (KRaft), Elasticsearch, Logstash and Kibana locally, create the
# Kafka topics and import the Kibana dashboard. All state lives in ./.data so
# your existing installations are left untouched.
source "$(dirname "$0")/_common.sh"

# ---------- Kafka (KRaft mode, no ZooKeeper) ----------
KAFKA_DATA="$DATA/kafka"
KAFKA_PROPS="$KAFKA_DATA/server.properties"
if [[ ! -f "$KAFKA_PROPS" ]]; then
  mkdir -p "$KAFKA_DATA/logs"
  sed "s#^log.dirs=.*#log.dirs=$KAFKA_DATA/logs#" "$KAFKA_HOME/config/server.properties" >"$KAFKA_PROPS"
  log "formatting Kafka storage"
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone \
    -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$KAFKA_PROPS" >/dev/null
fi
start_bg kafka "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_PROPS"
wait_for Kafka "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list

for topic in "$KAFKA_COMMENTS_TOPIC" "$KAFKA_ENTITIES_TOPIC"; do
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 >/dev/null
done
log "topics ready: $KAFKA_COMMENTS_TOPIC, $KAFKA_ENTITIES_TOPIC"

# ---------- Elasticsearch ----------
# Use a private config dir (copy of the install's, with config/elasticsearch.yml
# from this repo) so the installation itself is not modified.
ES_CONF="$DATA/elasticsearch-config"
if [[ ! -d "$ES_CONF" ]]; then
  cp -R "$ES_HOME/config" "$ES_CONF"
fi
cp "$ROOT/config/elasticsearch.yml" "$ES_CONF/elasticsearch.yml"
start_bg elasticsearch env ES_PATH_CONF="$ES_CONF" "$ES_HOME/bin/elasticsearch" \
  -Epath.data="$DATA/elasticsearch" -Epath.logs="$LOGS/elasticsearch"
wait_for Elasticsearch curl -sf "$ES_HOST/_cluster/health"

# Index template: entity names as keyword so Kibana can aggregate on them.
curl -sf -X PUT "$ES_HOST/_index_template/reddit-entities" -H 'Content-Type: application/json' -d "{
  \"index_patterns\": [\"$ES_INDEX*\"],
  \"template\": {
    \"settings\": {\"number_of_shards\": 1, \"number_of_replicas\": 0},
    \"mappings\": {\"properties\": {
      \"doc_id\":     {\"type\": \"keyword\"},
      \"subreddit\":  {\"type\": \"keyword\"},
      \"label\":      {\"type\": \"keyword\"},
      \"entity\":     {\"type\": \"keyword\"},
      \"entity_key\": {\"type\": \"keyword\"},
      \"count\":      {\"type\": \"long\"},
      \"@timestamp\": {\"type\": \"date\"}
    }}
  }
}" >/dev/null && log "index template installed"

# ---------- Logstash ----------
start_bg logstash "$LOGSTASH_HOME/bin/logstash" -f "$ROOT/config/logstash.conf" \
  --path.data "$DATA/logstash" --path.logs "$LOGS/logstash-internal"
wait_for Logstash curl -sf "http://localhost:9600/"

# ---------- Kibana ----------
start_bg kibana "$KIBANA_HOME/bin/kibana" -c "$ROOT/config/kibana.yml" --path.data="$DATA/kibana"
wait_for Kibana bash -c "curl -sf '$KIBANA_URL/api/status' | grep -q '\"level\":\"available\"'"

curl -sf -X POST "$KIBANA_URL/api/saved_objects/_import?overwrite=true" \
  -H 'kbn-xsrf: true' --form file=@"$ROOT/kibana/dashboard.ndjson" >/dev/null \
  && log "Kibana dashboard imported -> $KIBANA_URL/app/dashboards#/view/reddit-ner-dashboard"

log "stack is up. Next: run the Spark consumer and the producer (see README)."

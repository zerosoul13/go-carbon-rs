#!/usr/bin/env bash
# Container smoke for go-carbon-rs (BRO-216).
#
# Runs an image built by the stack's docker/go-carbon-rs.Dockerfile (the CI
# container-smoke job builds it from the commit under test and passes the image
# here) against a reachable ClickHouse, then proves the container:
#   1. becomes /readyz after the schema is reachable,
#   2. serves the Prometheus contract and accepts plaintext ingest, and
#   3. flushes the accepted points into ClickHouse.
#
# The container uses host networking so the same CLICKHOUSE_URL works for the
# process running on the host and inside the container. A ClickHouse service is
# required; CI provides one. For a local run:
#   docker run -d --name clickhouse-smoke -p 8123:8123 \
#     -e CLICKHOUSE_DB=graphite -e CLICKHOUSE_USER=brownfield \
#     -e CLICKHOUSE_PASSWORD=brownfield-demo \
#     -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
#     clickhouse/clickhouse-server:26.3.78.119
#   docker build --build-arg GO_CARBON_RS_REF="$(git rev-parse HEAD)" \
#     -f ../graphite-rs-stack/docker/go-carbon-rs.Dockerfile \
#     -t go-carbon-rs:ci .
#   GO_CARBON_RS_IMAGE=go-carbon-rs:ci ./scripts/container_smoke.sh
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
image="${GO_CARBON_RS_IMAGE:-go-carbon-rs:ci}"
clickhouse_url="${CLICKHOUSE_URL:-http://127.0.0.1:8123}"
clickhouse_url="${clickhouse_url%/}"
clickhouse_user="${CLICKHOUSE_USER:-brownfield}"
clickhouse_password="${CLICKHOUSE_PASSWORD:-brownfield-demo}"
clickhouse_database="${CLICKHOUSE_DATABASE:-graphite}"
clickhouse_table="${CLICKHOUSE_TABLE:-metrics}"
container_name="${GO_CARBON_SMOKE_CONTAINER:-go-carbon-rs-smoke-$$}"
config_dir="$(mktemp -d)"
# The image runs as uid 10001; the mounted config directory must be traversable.
chmod 755 "$config_dir"

cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then
    echo "--- container logs (tail) ---" >&2
    docker logs --tail=100 "$container_name" >&2 || true
  fi
  docker rm -f "$container_name" >/dev/null 2>&1 || true
  rm -rf "$config_dir"
  exit "$status"
}
trap cleanup EXIT

cat > "$config_dir/storage-schemas.conf" <<'EOF'
[default]
pattern = .*
retentions = 60s:24h
EOF

cat > "$config_dir/go-carbon.conf" <<EOF
[whisper]
schemas-file = "/etc/go-carbon/storage-schemas.conf"
[cache]
write-strategy = "max"
[tcp]
listen = "0.0.0.0:2003"
enabled = true
[udp]
enabled = false
[pickle]
enabled = false
[tags]
enabled = true
[carbonserver]
enabled = true
[prometheus]
enabled = true
endpoint = "/metrics"
listen = "127.0.0.1:9100"
[clickhouse]
url = "${clickhouse_url}"
database = "${clickhouse_database}"
table = "${clickhouse_table}"
batch-size = 100
flush-interval = "200ms"
EOF
chmod 644 "$config_dir/storage-schemas.conf" "$config_dir/go-carbon.conf"

docker run -d \
  --name "$container_name" \
  --network host \
  -e CLICKHOUSE_URL="$clickhouse_url" \
  -e CLICKHOUSE_DATABASE="$clickhouse_database" \
  -e CLICKHOUSE_TABLE="$clickhouse_table" \
  -e CLICKHOUSE_USER="$clickhouse_user" \
  -e CLICKHOUSE_PASSWORD="$clickhouse_password" \
  -v "$config_dir:/etc/go-carbon:ro" \
  "$image" >/dev/null

ready=0
for _ in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:9100/readyz >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
if [ "$ready" -ne 1 ]; then
  echo "FAIL container /readyz did not return 200 within 30s" >&2
  exit 1
fi
echo "ok: container /readyz returned 200"

python3 "$repo_root/scripts/metric_smoke.py" \
  --url http://127.0.0.1:9100/metrics \
  --send 127.0.0.1:2003 \
  --wait-seconds 30

rows="$(curl -fsS -u "$clickhouse_user:$clickhouse_password" \
  --get \
  --data-urlencode "database=$clickhouse_database" \
  --data-urlencode "query=SELECT count() FROM ${clickhouse_table} WHERE metric LIKE 'smoke.go_carbon_rs.%'" \
  "$clickhouse_url/")"
rows="$(printf '%s' "$rows" | tr -d '[:space:]')"
if ! [[ "$rows" =~ ^[0-9]+$ ]] || [ "$rows" -lt 3 ]; then
  echo "FAIL expected at least 3 smoke rows in ClickHouse ${clickhouse_database}.${clickhouse_table}, got: ${rows:-<empty>}" >&2
  exit 1
fi
echo "ok: ClickHouse ${clickhouse_database}.${clickhouse_table} stored ${rows} smoke rows via the container"

running="$(docker inspect -f '{{.State.Running}}' "$container_name")"
if [ "$running" != "true" ]; then
  echo "FAIL container is not running after smoke (State.Running=$running)" >&2
  exit 1
fi
echo "ok: container still running after smoke"

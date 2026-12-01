#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

run_dir=$(mktemp -d "${TMPDIR:-/tmp}/inventory-replay.XXXXXXXX")
trap 'rmdir "$run_dir"' EXIT
run_id="inventory-$(basename "$run_dir" | cut -d. -f2 | tr '[:upper:]' '[:lower:]')"
mkdir -p "runs/$run_id"
evidence="$PWD/runs/$run_id"
compose=(docker compose -p confluent-trust)
kafka_bin=/opt/kafka/bin

kafka() {
  local command=$1
  shift
  "${compose[@]}" exec -T kafka "$kafka_bin/kafka-$command.sh" \
    --bootstrap-server kafka:9092 "$@"
}

capture() {
  kafka console-consumer --topic "$1" --partition 0 --offset earliest \
    --max-messages "$2" --timeout-ms 30000 \
    --formatter-property print.partition=true --formatter-property print.offset=true
}

for variant in faulty deduplicated; do
  input="$run_id-$variant-in"
  output="$run_id-$variant-out"
  for topic in "$input" "$output"; do
    kafka topics --create --topic "$topic" --partitions 1 --replication-factor 1 \
      --config retention.ms=86400000
  done
  kafka console-producer --topic "$input" --command-property acks=all \
    < fixtures/inventory.jsonl
  capture "$input" 4 > "$evidence/$variant-input.tsv"
  kafka get-offsets --topic "$input" --time latest > "$evidence/$variant-input-offsets.txt"
  sink_table=${output//-/_}
  cat sql/replay-tables.sql "sql/$variant.sql" |
    sed -e "s/@INPUT_TOPIC@/$input/g" -e "s/@OUTPUT_TOPIC@/$output/g" \
      -e "s/inventory_result/$sink_table/g" \
      > "$evidence/$variant.sql"
  if ! "${compose[@]}" exec -T jobmanager /opt/flink/bin/sql-client.sh \
      -f /dev/stdin < "$evidence/$variant.sql" > "$evidence/$variant-flink.log" 2>&1; then
    tail -60 "$evidence/$variant-flink.log" >&2
    exit 1
  fi
  "${compose[@]}" exec -T jobmanager curl -fsS http://localhost:8081/jobs/overview \
    > "$evidence/$variant-flink-jobs.json"
  capture "$output" 1 > "$evidence/$variant-output.tsv"
  kafka get-offsets --topic "$output" --time latest > "$evidence/$variant-output-offsets.txt"
done

python3 scripts/verify.py "$evidence" "$run_id"
printf 'Evidence saved to %s\n' "$evidence"

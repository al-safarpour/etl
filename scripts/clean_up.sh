#!/usr/bin/env bash
# Reset the whole project: stop every container and DELETE ALL DATA
#   - API data:        PostgreSQL metadata (sources, pipelines, mappings, schema versions, errors, metrics)
#   - Kafka data:      all topics, consumer offsets and the Kafka Connect connectors/offsets
#   - ClickHouse data: all replicated tables and views
#   - Oracle data:     the demo, playground and "your own" test Oracles (tests/demo, tests/playground, tests/oracle)
#   - plus the Debezium secrets volume, leftover volumes from the old project name and logs/*.log
# Docker images are kept, so starting again needs no download or build.
#   scripts/clean_up.sh                  list what will be deleted, ask, delete
#   scripts/clean_up.sh --yes            no question
#   scripts/clean_up.sh --start [--yes]  delete, then start everything again empty (stack + all test Oracles)
set -euo pipefail
cd "$(dirname "$0")/.."

YES=no; START=no
for arg in "$@"; do
  case "$arg" in
    --yes) YES=yes ;;
    --start) START=yes ;;
    *) echo "usage: scripts/clean_up.sh [--yes] [--start]" >&2; exit 1 ;;
  esac
done

TEST_ORACLES=(tests/demo/docker-compose.yml tests/playground/docker-compose.yml tests/oracle/docker-compose.yml)
OLD_PROJECT=oracle-clickhouse-replication   # volumes from before the project was renamed
PROJECTS="etl-pipeline-manager|cdc-demo|cdc-playground|cdc-my-oracle|$OLD_PROJECT"

containers=$(docker ps -a --format '{{.Names}}' | grep -E "^($PROJECTS)-|^my-oracle$" || true)
volumes=$(docker volume ls --format '{{.Name}}' | grep -E "^($PROJECTS)_" || true)
logs=$(ls logs/*.log 2>/dev/null || true)

if [ -n "$containers$volumes$logs" ]; then
  printf '\033[1;31mThis permanently deletes:\033[0m\n'
  list() { echo "$1"; echo "${2:-(none)}" | sed 's/^/  /'; }
  describe() {
    case "$1" in
      *postgres_data) echo "$1   (API data: sources, pipelines, mappings, metrics)" ;;
      *kafka_data) echo "$1   (Kafka data: topics, consumer and connector offsets)" ;;
      *clickhouse_data) echo "$1   (ClickHouse data: replicated tables and views)" ;;
      *oracle_data) echo "$1   (Oracle data: the test database)" ;;
      *connect_secrets) echo "$1   (Debezium connection secrets)" ;;
      *) echo "$1" ;;
    esac
  }
  list "Containers:" "$containers"
  list "Data volumes:" "$(for v in $volumes; do describe "$v"; done)"
  list "Log files:" "$logs"
  if [ "$YES" != yes ]; then
    read -r -p "Continue? [y/N] " answer
    [[ "$answer" =~ ^[Yy]$ ]] || { echo "Cancelled; nothing was deleted."; exit 1; }
  fi

  # Test Oracles first: they are attached to the main stack's network.
  for file in "${TEST_ORACLES[@]}"; do
    docker compose -f "$file" down -v --remove-orphans
  done
  docker compose down -v --remove-orphans
  remaining=$(docker volume ls --format '{{.Name}}' | grep -E "^($PROJECTS)_" || true)
  if [ -n "$remaining" ]; then
    echo "$remaining" | xargs docker volume rm
  fi
  rm -f logs/*.log
  printf '\033[1;32mAll API, Kafka, ClickHouse and Oracle data was deleted.\033[0m\n'
else
  echo "Nothing to clean up."
fi

if [ "$START" = yes ]; then
  echo "Starting everything again with empty data..."
  docker compose --progress quiet up -d --build
  for file in "${TEST_ORACLES[@]}"; do
    docker compose -f "$file" --progress quiet up -d
  done
  set -a; . ./.env; set +a
  until curl -fs "http://localhost:${API_HOST_PORT:-8000}/ready" >/dev/null 2>&1; do sleep 3; done
  printf '\033[1;32mThe stack is running with empty data. The test Oracles are initialising (first start takes a few\n'
  printf 'minutes; the demo and playground ones enable CDC by themselves, my-oracle starts without CDC).\033[0m\n'
else
  echo "Start again with: scripts/clean_up.sh --start, docker compose up -d --build, scripts/demo.sh or tests/playground/run_playground.sh"
fi

#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  manage.sh  –  Kafka Stack Helper Script
#  Usage: ./manage.sh <command> [args]
# ═══════════════════════════════════════════════════════════════

set -euo pipefail

BROKER="kafka:29092"
CONTAINER="kafka"

# Load .env so we can reference variables
set -o allexport
source "$(dirname "$0")/.env"
set +o allexport

# ── Colours ──────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

info()    { echo -e "${CYAN}[INFO]${RESET}  $*"; }
success() { echo -e "${GREEN}[OK]${RESET}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${RESET}  $*"; }
error()   { echo -e "${RED}[ERR]${RESET}   $*"; exit 1; }

run_kafka() {
  docker exec -it "$CONTAINER" "$@"
}

# ── Commands ─────────────────────────────────────────────────
cmd_up() {
  info "Creating host volume directories..."
  mkdir -p volumes/kafka-data volumes/kafka-logs
  info "Starting Kafka stack..."
  docker compose up -d
  success "Stack started. Kafka UI → http://localhost:${KAFKA_UI_PORT}"
}

cmd_down() {
  warn "Stopping stack (volumes preserved)..."
  docker compose down
}

cmd_reset() {
  warn "Stopping stack AND wiping all volumes..."
  read -rp "Are you sure? This deletes all data. [y/N] " CONFIRM
  [[ "$CONFIRM" =~ ^[Yy]$ ]] || { info "Aborted."; exit 0; }
  docker compose down -v
  rm -rf volumes/
  success "Volumes wiped."
}

cmd_status() {
  docker compose ps
}

cmd_logs() {
  SVCNAME="${1:-kafka}"
  docker compose logs -f "$SVCNAME"
}

cmd_topics() {
  info "Listing all topics on $BROKER"
  run_kafka kafka-topics --bootstrap-server "$BROKER" --list
}

cmd_create_topic() {
  TOPIC="${1:?Usage: ./manage.sh create-topic <name> [partitions] [replication]}"
  PARTS="${2:-3}"
  REPL="${3:-1}"
  info "Creating topic '$TOPIC' (partitions=$PARTS replication=$REPL)"
  run_kafka kafka-topics --bootstrap-server "$BROKER" \
    --create --if-not-exists \
    --topic "$TOPIC" \
    --partitions "$PARTS" \
    --replication-factor "$REPL"
  success "Topic '$TOPIC' created."
}

cmd_describe_topic() {
  TOPIC="${1:?Usage: ./manage.sh describe <topic>}"
  run_kafka kafka-topics --bootstrap-server "$BROKER" --describe --topic "$TOPIC"
}

cmd_delete_topic() {
  TOPIC="${1:?Usage: ./manage.sh delete-topic <topic>}"
  warn "Deleting topic '$TOPIC'..."
  run_kafka kafka-topics --bootstrap-server "$BROKER" --delete --topic "$TOPIC"
  success "Topic '$TOPIC' deleted."
}

cmd_produce() {
  TOPIC="${1:?Usage: ./manage.sh produce <topic>}"
  info "Starting CLI producer for topic '$TOPIC'. Type messages, Ctrl+C to exit."
  run_kafka kafka-console-producer \
    --bootstrap-server "$BROKER" \
    --topic "$TOPIC"
}

cmd_consume() {
  TOPIC="${1:?Usage: ./manage.sh consume <topic> [group-id]}"
  GROUP="${2:-cli-consumer}"
  info "Consuming from '$TOPIC' (group=$GROUP) from beginning. Ctrl+C to exit."
  run_kafka kafka-console-consumer \
    --bootstrap-server "$BROKER" \
    --topic "$TOPIC" \
    --group "$GROUP" \
    --from-beginning
}

cmd_consumer_groups() {
  info "Active consumer groups:"
  run_kafka kafka-consumer-groups --bootstrap-server "$BROKER" --list
}

cmd_lag() {
  GROUP="${1:?Usage: ./manage.sh lag <group-id>}"
  info "Consumer lag for group '$GROUP':"
  run_kafka kafka-consumer-groups \
    --bootstrap-server "$BROKER" \
    --describe \
    --group "$GROUP"
}

cmd_config() {
  TOPIC="${1:?Usage: ./manage.sh config <topic>}"
  run_kafka kafka-configs \
    --bootstrap-server "$BROKER" \
    --describe \
    --entity-type topics \
    --entity-name "$TOPIC"
}

cmd_help() {
  echo -e "${BOLD}Kafka Stack – manage.sh${RESET}"
  echo ""
  echo -e "${CYAN}Lifecycle:${RESET}"
  echo "  up                         Start the full stack"
  echo "  down                       Stop (keep volumes)"
  echo "  reset                      Stop + wipe ALL data"
  echo "  status                     Show container status"
  echo "  logs [service]             Tail logs (default: kafka)"
  echo ""
  echo -e "${CYAN}Topics:${RESET}"
  echo "  topics                     List all topics"
  echo "  create-topic <n> [p] [r]   Create topic (partitions, replication)"
  echo "  describe <topic>           Show topic details"
  echo "  delete-topic <topic>       Delete a topic"
  echo "  config <topic>             Show topic config overrides"
  echo ""
  echo -e "${CYAN}Produce / Consume:${RESET}"
  echo "  produce <topic>            Interactive CLI producer"
  echo "  consume <topic> [group]    Consume from beginning"
  echo ""
  echo -e "${CYAN}Consumer Groups:${RESET}"
  echo "  consumer-groups            List all groups"
  echo "  lag <group-id>             Show consumer lag per partition"
}

# ── Dispatcher ───────────────────────────────────────────────
COMMAND="${1:-help}"
shift || true

case "$COMMAND" in
  up)               cmd_up ;;
  down)             cmd_down ;;
  reset)            cmd_reset ;;
  status)           cmd_status ;;
  logs)             cmd_logs "$@" ;;
  topics)           cmd_topics ;;
  create-topic)     cmd_create_topic "$@" ;;
  describe)         cmd_describe_topic "$@" ;;
  delete-topic)     cmd_delete_topic "$@" ;;
  produce)          cmd_produce "$@" ;;
  consume)          cmd_consume "$@" ;;
  consumer-groups)  cmd_consumer_groups ;;
  lag)              cmd_lag "$@" ;;
  config)           cmd_config "$@" ;;
  help|--help|-h)   cmd_help ;;
  *)                error "Unknown command '$COMMAND'. Run './manage.sh help'" ;;
esac
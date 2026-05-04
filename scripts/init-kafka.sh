#!/usr/bin/env bash

set -euo pipefail

BOOTSTRAP_SERVERS="kafka-1:19093,kafka-2:19093,kafka-3:19093"
ADMIN_CONFIG="/etc/kafka/client-config/clients/admin.properties"

wait_for_cluster() {
  until kafka-broker-api-versions \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" >/dev/null 2>&1; do
    sleep 5
  done
}

create_topics() {
  kafka-topics \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --create \
    --if-not-exists \
    --topic topic-1 \
    --partitions 3 \
    --replication-factor 3

  kafka-topics \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --create \
    --if-not-exists \
    --topic topic-2 \
    --partitions 3 \
    --replication-factor 3
}

configure_acls() {
  kafka-acls \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --add \
    --allow-principal "User:CN=producer-app" \
    --operation Write \
    --operation Describe \
    --topic topic-1

  kafka-acls \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --add \
    --allow-principal "User:CN=producer-app" \
    --operation Write \
    --operation Describe \
    --topic topic-2

  kafka-acls \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --add \
    --allow-principal "User:CN=consumer-app" \
    --operation Read \
    --operation Describe \
    --topic topic-1

  kafka-acls \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --add \
    --allow-principal "User:CN=consumer-app" \
    --operation Read \
    --group consumer-group
}

main() {
  wait_for_cluster
  create_topics
  configure_acls

  kafka-topics \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --command-config "$ADMIN_CONFIG" \
    --list
}

main "$@"

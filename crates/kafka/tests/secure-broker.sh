#!/usr/bin/env bash
# Sobe um Kafka com duas portas, uma aberta e uma com TLS, senha e permissões, e escreve as variáveis de todos os testes
# deste crate. Apague com: docker rm -fv pd-kafka-tls
#
#   crates/kafka/tests/secure-broker.sh PASTA   a pasta recebe os certificados
set -euo pipefail
dir=${1:?informe uma pasta para os certificados}
mkdir -p "$dir"
cd "$dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=pipedeck-teste-ca -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 -keyout broker.key -out broker.csr 2>/dev/null
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -out broker.pem \
  -extfile <(echo subjectAltName=IP:127.0.0.1) 2>/dev/null

# O contêiner copia a variável para um arquivo de propriedades, em uma linha só.
escaped() { cat "$@" | awk '{printf "%s\\n", $0}'; }
free() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
plain=$(free) secure=$(free)
login=org.apache.kafka.common.security.plain.PlainLoginModule
docker run --detach --name pd-kafka-tls --memory 600m -p "127.0.0.1:$plain:19092" -p "127.0.0.1:$secure:19093" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENERS=CONTROLLER://:9093,INNER://:9094,HOST://:19092,SECURE://:19093 \
  -e "KAFKA_ADVERTISED_LISTENERS=INNER://localhost:9094,HOST://127.0.0.1:$plain,SECURE://127.0.0.1:$secure" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=INNER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INNER:PLAINTEXT,HOST:PLAINTEXT,SECURE:SASL_SSL \
  -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
  -e "KAFKA_LISTENER_NAME_SECURE_PLAIN_SASL_JAAS_CONFIG=$login required user_admin=\"pipedeck\" user_leitor=\"pipedeck\";" \
  -e KAFKA_SSL_KEYSTORE_TYPE=PEM -e "KAFKA_SSL_KEYSTORE_KEY=$(escaped broker.key)" \
  -e "KAFKA_SSL_KEYSTORE_CERTIFICATE_CHAIN=$(escaped broker.pem ca.pem)" \
  -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
  -e 'KAFKA_SUPER_USERS=User:ANONYMOUS;User:admin' \
  -e KAFKA_LOG_CLEANER_BACKOFF_MS=1000 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 apache/kafka-native:4.4.0 >/dev/null
echo "PIPEDECK_TEST_KAFKA=127.0.0.1:$plain"
echo "PIPEDECK_TEST_KAFKA_TLS=127.0.0.1:$secure"
echo "PIPEDECK_TEST_KAFKA_CA=$PWD/ca.pem"

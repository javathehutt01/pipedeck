#!/usr/bin/env bash
# Sobe os sistemas que os testes de integração usam e escreve o endereço de cada um, como VARIAVEL=valor.
#
#   scripts/test-services.sh up [postgres mysql mongodb kafka s3 state]   sem nomes, sobe todos
#   scripts/test-services.sh logs
#   scripts/test-services.sh down
#
# POSTGRES_IMAGE=postgres:15 troca a versão da origem Postgres.
# Os dados ficam na memória do contêiner e somem com ele. As portas são livres e só atendem esta máquina.
set -euo pipefail
cd "$(dirname "$0")/.."

label=pipedeck.test-services=1
all=(postgres mysql mongodb kafka s3 state)

image() { # As imagens são as do compose.yaml, para haver uma versão só de cada sistema.
  grep -om1 "image: $1[:@].*" compose.yaml | cut -d' ' -f2
}

start() { # nome, memória, imagem, e depois as opções do docker até "--" e o comando
  local name=pd-test-$1 memory=$2 image=$3 options=()
  shift 3
  while [ $# -gt 0 ] && [ "$1" != -- ]; do options+=("$1"); shift; done
  [ $# -eq 0 ] || shift
  docker run --detach --name "$name" --label "$label" --memory "$memory" ${options[@]+"${options[@]}"} "$image" "$@" >/dev/null
}

port() { docker port "pd-test-$1" "$2/tcp" | head -1 | sed 's/.*://'; }

wait_for() { # nome, e depois o comando que dá certo quando o sistema está pronto
  local name=pd-test-$1 deadline=$((SECONDS + 60))
  shift
  while [ $SECONDS -lt $deadline ]; do
    if docker exec "$name" "$@" >/dev/null 2>&1; then return; fi
    [ "$(docker inspect --format '{{.State.Running}}' "$name")" = true ] || break
    sleep 1
  done
  docker logs --tail 30 "$name" >&2
  echo "erro: $name não ficou pronto" >&2
  exit 1
}

up() {
  local service p
  for service in "$@"; do
    case $service in
      postgres)
        # O log também fica na memória. Sem este teto, a tabela de um milhão de linhas dos testes derruba o banco.
        start postgres 1g "${POSTGRES_IMAGE:-$(image postgres)}" -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql -e POSTGRES_PASSWORD=pipedeck \
          -- -c wal_level=logical -c max_replication_slots=50 -c max_wal_senders=50 -c fsync=off -c max_wal_size=128MB ;;
      state)
        start state 1g "$(image postgres)" -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql -e POSTGRES_PASSWORD=pipedeck \
          -- -c fsync=off -c max_wal_size=128MB ;;
      mysql)
        start mysql 1200m "$(image mysql)" -p 127.0.0.1::3306 --tmpfs /var/lib/mysql -e MYSQL_ROOT_PASSWORD=pipedeck -e MYSQL_DATABASE=pipedeck \
          -- --server-id=1 --binlog-row-metadata=FULL --innodb-buffer-pool-size=64M --performance-schema=OFF ;;
      mongodb)
        # O replica set do ready.js usa o nome "mongo".
        start mongodb 1g "$(image mongo)" --hostname mongo -p 127.0.0.1::27017 --tmpfs /data/db -v "$PWD/deploy/dev/mongo:/dev-scripts:ro" \
          -- --replSet rs0 --bind_ip_all --wiredTigerCacheSizeGB 0.25 ;;
      kafka)
        # O Kafka diz ao cliente em que porta ele atende, então a porta precisa ser conhecida antes. Ele também fala
        # consigo mesmo para confirmar uma transação, e a porta desta máquina não existe dentro do contêiner: por isso
        # há um listener só para ele.
        p=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
        start kafka 600m "$(image apache/kafka-native)" -p "127.0.0.1:$p:19092" \
          -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
          -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENERS=CONTROLLER://:9093,INNER://:9094,HOST://:19092 \
          -e "KAFKA_ADVERTISED_LISTENERS=INNER://localhost:9094,HOST://127.0.0.1:$p" -e KAFKA_INTER_BROKER_LISTENER_NAME=INNER \
          -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INNER:PLAINTEXT,HOST:PLAINTEXT \
          -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
          -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 ;;
      s3)
        start s3 300m "$(image pgsty/minio)" -p 127.0.0.1::9000 --tmpfs /data --entrypoint sh \
          -e MINIO_ROOT_USER=pipedeck -e MINIO_ROOT_PASSWORD=pipedeck-dev \
          -- -c 'mkdir -p /data/pipedeck && exec minio server /data' ;;
      *) echo "erro: serviço desconhecido: $service. Use ${all[*]}" >&2; exit 1 ;;
    esac
  done
  for service in "$@"; do
    case $service in
      # A imagem abre um banco provisório antes do definitivo. Só o definitivo atende em TCP.
      postgres) wait_for postgres pg_isready -h 127.0.0.1 -U postgres
        echo "PIPEDECK_TEST_POSTGRES=postgres://postgres:pipedeck@127.0.0.1:$(port postgres 5432)/postgres" ;;
      state) wait_for state pg_isready -h 127.0.0.1 -U postgres
        echo "PIPEDECK_TEST_STATE=postgres://postgres:pipedeck@127.0.0.1:$(port state 5432)/postgres" ;;
      mysql) wait_for mysql mysql -h127.0.0.1 -uroot -ppipedeck -e 'select 1' pipedeck
        echo "PIPEDECK_TEST_MYSQL=mysql://root:pipedeck@127.0.0.1:$(port mysql 3306)/pipedeck" ;;
      mongodb) wait_for mongodb mongosh --quiet --file /dev-scripts/ready.js
        echo "PIPEDECK_TEST_MONGODB=mongodb://127.0.0.1:$(port mongodb 27017)/?directConnection=true" ;;
      kafka) wait_for kafka bash -c '</dev/tcp/127.0.0.1/19092'
        echo "PIPEDECK_TEST_KAFKA=127.0.0.1:$(port kafka 19092)" ;;
      s3) wait_for s3 curl -sf http://127.0.0.1:9000/minio/health/live
        echo "PIPEDECK_TEST_S3=http://pipedeck:pipedeck-dev@127.0.0.1:$(port s3 9000)/pipedeck" ;;
    esac
  done
}

containers() { docker ps --all --quiet --filter "label=$label"; }

case ${1:-} in
  up) shift; if [ $# -eq 0 ]; then up "${all[@]}"; else up "$@"; fi ;;
  logs) for id in $(containers); do docker inspect --format '== {{.Name}}' "$id"; docker logs --tail 100 "$id" 2>&1; done ;;
  down) containers | while read -r id; do docker rm --force --volumes "$id" >/dev/null; done ;;
  *) sed -n '2,9s/^# \{0,1\}//p' "$0"; exit 2 ;;
esac

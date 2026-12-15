#!/bin/sh

set -eu

PREFIX=${1:-}
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}

if [ "$#" -ne 1 ] || [ -z "$PREFIX" ] || [ "${#PREFIX}" -gt 238 ]; then
    echo "Использование: scripts/create-topics.sh <префикс>, например eos или alos" >&2
    exit 2
fi
case "$PREFIX" in
    -*|.|..|*[!a-zA-Z0-9._-]*)
        echo "Недопустимый префикс топиков: $PREFIX" >&2
        exit 2
        ;;
esac

topics() {
    kafka-topics.sh --bootstrap-server "$BS" "$@"
}

escaped_prefix=$(printf '%s' "$PREFIX" | sed 's/\./[.]/g')
pattern="^(transfers|${escaped_prefix}[.](ledger|balances|duplicates))$"

echo "→ Пересоздаю transfers, $PREFIX.ledger, $PREFIX.balances и $PREFIX.duplicates"
topics --delete --if-exists --topic "$pattern"

attempt=0
while true; do
    existing=$(topics --list)
    if ! printf '%s\n' "$existing" | grep -Eq "$pattern"; then
        break
    fi
    if [ "$attempt" -ge 30 ]; then
        echo "Kafka не завершила удаление топиков за 30 попыток" >&2
        exit 1
    fi
    attempt=$((attempt + 1))
    sleep 1
done

create_topic() {
    name=$1
    shift
    topics --create --topic "$name" --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 "$@"
}

for topic in transfers "$PREFIX.ledger" "$PREFIX.duplicates"; do
    create_topic "$topic" --config cleanup.policy=delete \
        --config retention.ms=-1 --config retention.bytes=-1
done
create_topic "$PREFIX.balances" --config cleanup.policy=compact

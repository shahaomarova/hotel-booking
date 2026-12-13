#!/bin/bash
# создание топиков
set -e
BS="kafka1:9092,kafka2:9092,kafka3:9092"
KT=/opt/kafka/bin/kafka-topics.sh

until $KT --bootstrap-server "$BS" --list >/dev/null 2>&1; do sleep 2; done

for topic in reservations.events payments.events; do
    $KT --bootstrap-server "$BS" --create --if-not-exists --topic "$topic" \
        --partitions 6 --replication-factor 3 --config min.insync.replicas=2
done

$KT --bootstrap-server "$BS" --describe --topic reservations.events
echo "topics ready"

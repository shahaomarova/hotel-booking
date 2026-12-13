#!/bin/bash
# запуск реплики
set -e

# копия primary
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    mkdir -p "$PGDATA"
    chown -R postgres:postgres "$PGDATA"
    chmod 700 "$PGDATA"
    until gosu postgres pg_basebackup \
            -d "host=$PRIMARY_HOST port=5432 user=replicator password=$REPLICATION_PASSWORD application_name=replica1" \
            -D "$PGDATA" -R -X stream -S replica1 -c fast; do
        echo "primary not ready, retry"
        rm -rf "${PGDATA:?}"/*
        sleep 3
    done
fi

chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
exec gosu postgres postgres -c hot_standby=on -c max_connections=200

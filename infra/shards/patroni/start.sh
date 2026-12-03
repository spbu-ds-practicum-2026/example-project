#!/bin/sh
set -eu
export PATRONI_NAME="${POD_NAME:?missing member name}"
export PATRONI_SCOPE="${SCOPE:?missing shard scope}"
export PATRONI_POSTGRESQL_CONNECT_ADDRESS="$POD_NAME:5432"
export PATRONI_RESTAPI_CONNECT_ADDRESS="$POD_NAME:8008"
exec /opt/patroni/bin/patroni /etc/patroni.yml

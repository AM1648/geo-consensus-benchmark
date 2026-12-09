#!/bin/sh
set -eu
mkdir -p /run/geo
/bin/sh /config/shape.sh
tc -j qdisc show dev eth0 > /run/geo/qdisc.json
tc -j filter show dev eth0 > /run/geo/filters.json
exec setpriv --reuid "$BENCH_UID" --regid "$BENCH_GID" --clear-groups \
    /opt/geo/node/bin/node /config/node.json "$@"

# The image's health check, run by bash. It asks the node's own
# /healthz, which answers 200 while the node is serving. That goes over
# plain HTTP on the metrics port, so it works the same whether the node
# uses TLS or not. The image has no curl, so bash opens the connection
# itself.
#
# The port is the one in FERRUMLOG_METRICS_LISTEN. A node started with
# --no-metrics, or with --metrics-listen on the command line, needs its
# own health check.
set -eu
port="${FERRUMLOG_METRICS_LISTEN##*:}"
exec 3<>"/dev/tcp/127.0.0.1/${port:-9101}"
printf 'GET /healthz HTTP/1.0\r\n\r\n' >&3
read -r _ status _ <&3
[ "$status" = 200 ]

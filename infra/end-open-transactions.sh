#!/usr/bin/env bash
# Ends every transaction still open on these topics. Runs inside the Kafka container,
# as part of `make jobs-fresh`, while the jobs that write in transactions are stopped.
#
#   end-open-transactions.sh topic:partitions...
#
# If Kafka loses its latest data in a crash, it can forget a transaction that is still
# open in a topic. Nothing ends it then, and it holds back everything after it from
# readers that only want committed trades.
set -euo pipefail

# Without a limit, this would wait forever for a topic that doesn't exist.
transactions() { timeout 60 kafka-transactions --bootstrap-server kafka:29092 "$@" 2>/dev/null; }

end_open() { # topic partition
  transactions describe-producers --topic "$1" --partition "$2" |
    awk 'NR > 1 && $NF ~ /^[0-9]+$/ {print $NF}' |
    while read -r start; do
      transactions abort --topic "$1" --partition "$2" --start-offset "$start" </dev/null
      echo "$1 partition $2: ended the transaction open since offset $start"
    done
}

for topic in "$@"; do
  for ((partition = 0; partition < ${topic#*:}; partition++)); do
    end_open "${topic%:*}" "$partition" &
    while (($(jobs -rp | wc -l) >= 4)); do wait -n; done     # each starts a JVM
  done
done
wait

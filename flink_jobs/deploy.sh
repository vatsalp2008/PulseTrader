#!/usr/bin/env bash
# Deploys (or upgrades) the three jobs, keeping their state.
#
#   deploy.sh        stop each running job with a savepoint, then start the new
#                    build from it. A job that isn't running resumes from its
#                    newest savepoint or checkpoint.
#   deploy.sh stop   stop every job with a savepoint.
#   deploy.sh cancel stop every job without saving.
#   deploy.sh fresh  start each job from the newest trade, ignoring saved state.
#                    For when Kafka has lost data: the saved state then points past
#                    the end of its topics, and at transactions it has forgotten.
set -euo pipefail

MODE="${1:-upgrade}"
JOBMANAGER="${JOBMANAGER:-jobmanager:8081}"
STATE=/flink-state
JAR=/opt/pulsetrader/jobs.jar
# Older state is ignored. By then Kafka has deleted the trades it points at, and
# once Kafka also forgets its transactions (48h) the jobs could not start from it.
MAX_STATE_AGE_MIN=$((24 * 60))
# Per job. Three jobs at 2 fill the TaskManager's 6 slots.
PARALLELISM="${PARALLELISM:-2}"

# Upstream first, so topics and schemas exist before they are read.
JOBS=(
  "trade-normalizer com.pulsetrader.normalizer.TradeNormalizerJob"
  "windowed-aggregator com.pulsetrader.aggregator.WindowedAggregatorJob"
  "anomaly-detector com.pulsetrader.detector.AnomalyDetectorJob"
)

flink() { /opt/flink/bin/flink "$@"; }

job_id() { # name -> id of the unfinished job with that name, if any
  curl -fsS "http://$JOBMANAGER/jobs/overview" |
    tr '{' '\n' | grep "\"name\":\"$1\"" |
    grep -E '"state":"(RUNNING|RESTARTING|CREATED|INITIALIZING|FAILING)"' |
    sed -E 's/.*"jid":"([0-9a-f]+)".*/\1/' | head -1 || true
}

stop_job() { # name id
  echo "$1: stopping with a savepoint"
  if ! flink stop -m "$JOBMANAGER" --type canonical --savepointPath "file://$STATE/savepoints/$1" "$2" >/tmp/stop.log 2>&1; then
    # A job that is failing can't take a savepoint; its last checkpoint still works.
    echo "$1: savepoint failed, cancelling (will resume from its last checkpoint)"
    flink cancel -m "$JOBMANAGER" "$2" >/dev/null 2>&1
  fi
}

newest_state() { # name -> directory of its newest recent savepoint or checkpoint
  find "$STATE/savepoints/$1" "$STATE/checkpoints/$1" -name _metadata -mmin "-$MAX_STATE_AGE_MIN" \
    -printf '%T@ %h\n' 2>/dev/null | sort -rn | head -1 | cut -d' ' -f2- || true
}

start_job() { # name class
  local from="" resume=() start_from=committed
  if [[ "$MODE" == fresh ]]; then start_from=latest; else from=$(newest_state "$1"); fi
  if [[ -n "$from" ]]; then
    echo "$1: starting from ${from#"$STATE"/}"
    resume=(-s "file://$from")
  else
    echo "$1: starting fresh"
  fi
  # A new transaction prefix per deployment: with a reused one, a fresh start would
  # first have to check every transaction id used before. State from the previous
  # deployment remembers its own prefix, so its leftovers are still cleaned up.
  TRANSACTION_PREFIX="$(date +%s)" START_FROM="$start_from" flink run -d -m "$JOBMANAGER" -p "$PARALLELISM" \
    -Dexecution.checkpointing.dir="file://$STATE/checkpoints/$1" \
    "${resume[@]}" -c "$2" "$JAR" >/tmp/run.log 2>&1 || { cat /tmp/run.log; exit 1; }
}

# A job counts as RUNNING before its tasks have a worker, so look at the tasks.
wait_running() { # name
  local id statuses
  for _ in $(seq 120); do
    id=$(job_id "$1")
    statuses=$([[ -n "$id" ]] && curl -fsS "http://$JOBMANAGER/jobs/$id" | grep -oE '"status":"[A-Z]+"' | sort -u || true)
    [[ "$statuses" == '"status":"RUNNING"' ]] && { echo "$1: running"; return; }
    sleep 1
  done
  echo "$1: did not start, see the Flink UI"; exit 1
}

for job in "${JOBS[@]}"; do
  read -r name class <<<"$job"
  id=$(job_id "$name")
  if [[ -n "$id" && "$MODE" =~ ^(cancel|fresh)$ ]]; then
    echo "$name: cancelling"
    flink cancel -m "$JOBMANAGER" "$id" >/dev/null 2>&1
  elif [[ -n "$id" ]]; then
    stop_job "$name" "$id"
  fi
  [[ "$MODE" =~ ^(stop|cancel)$ ]] && continue
  start_job "$name" "$class"
  wait_running "$name"
done

# Running jobs keep touching their own directories, so this only removes leftovers.
find "$STATE"/savepoints "$STATE"/checkpoints -mindepth 2 -maxdepth 2 -mmin "+$MAX_STATE_AGE_MIN" \
  -exec rm -rf {} + 2>/dev/null || true

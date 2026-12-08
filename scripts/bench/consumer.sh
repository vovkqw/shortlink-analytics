#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

N="${N:-1000000}"
BROKERS="${BROKERS:-localhost:29092}"
TOPIC="${TOPIC:-link.clicks}"
CONSUMER_METRICS="${CONSUMER_METRICS:-http://127.0.0.1:9092/metrics}"
TIMEOUT="${TIMEOUT:-1200}"

if [[ ! "$N" =~ ^[1-9][0-9]*$ ]]; then
	echo "consumer-bench: N must be a positive integer" >&2
	exit 1
fi
if [[ ! "$TIMEOUT" =~ ^[1-9][0-9]*$ ]]; then
	echo "consumer-bench: TIMEOUT must be a positive integer" >&2
	exit 1
fi

scrape_consumed() {
	curl -fsS --max-time 5 "$CONSUMER_METRICS" | awk '
		$1 == "clicks_consumed_total" {
			printf "%.0f\n", $2
			found = 1
			exit
		}
		END {
			if (!found) exit 1
		}
	'
}

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT
producer_bin="$tmp_dir/producer"

echo "building benchmark producer..."
if ! go build -o "$producer_bin" ./scripts/bench/producer; then
	echo "consumer-bench: producer build failed" >&2
	exit 1
fi

if ! baseline="$(scrape_consumed)"; then
	echo "consumer-bench: cannot read clicks_consumed_total from $CONSUMER_METRICS" >&2
	exit 1
fi
echo "baseline clicks_consumed_total=$baseline"

start_seconds=$SECONDS
deadline=$((start_seconds + TIMEOUT))

echo "producing N=$N to topic=$TOPIC brokers=$BROKERS"
# Isolate consumer throughput from the production producer queue: the benchmark
# explicitly overrides the production 10k buffer with a queue sized for N.
if ! "$producer_bin" -n "$N" -brokers "$BROKERS" -topic "$TOPIC" -buffer "$N"; then
	echo "consumer-bench: producer failed" >&2
	exit 1
fi

if ((SECONDS >= deadline)); then
	echo "consumer-bench: producer exceeded timeout ${TIMEOUT}s" >&2
	exit 1
fi

echo "waiting for consumer delta >= $N (timeout ${TIMEOUT}s)..."
while :; do
	if ! current="$(scrape_consumed)"; then
		echo "consumer-bench: cannot read clicks_consumed_total from $CONSUMER_METRICS" >&2
		exit 1
	fi
	delta=$((current - baseline))
	if ((delta >= N)); then
		break
	fi
	if ((SECONDS >= deadline)); then
		echo "consumer-bench: timeout after ${TIMEOUT}s, delta=$delta of $N" >&2
		exit 1
	fi
	sleep 1
done

elapsed=$((SECONDS - start_seconds))
if ((elapsed <= 0)); then
	elapsed=1
fi

throughput="$(awk -v n="$N" -v seconds="$elapsed" 'BEGIN { printf "%.0f", n / seconds }')"
printf 'baseline=%d consumed=%d delta=%d elapsed_s=%d throughput_events_per_s=%s\n' \
	"$baseline" "$current" "$delta" "$elapsed" "$throughput"

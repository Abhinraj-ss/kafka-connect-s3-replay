#!/usr/bin/env bash
# Verifies an S3 Replay Source run against a real Kafka cluster: for every partition of the
# target (replayed) topic, checks that the replayed x-replay-src-offset headers are exactly the
# contiguous range of offsets the source topic actually has, in order, with no duplicates.
#
# This does not compare record bytes (JsonFormat may re-serialise JSON; see README "File formats"),
# it checks the identity the connector itself promises: every source offset replayed exactly once,
# in order. Pair it with a manual key/value spot check for byte-exactness when using ByteArrayFormat.
#
# Usage:
#   verify-replay.sh <bootstrap-servers> <source-topic> <target-topic> [timeout-ms]
#
# Requires kafka-get-offsets.sh (or kafka-run-class.sh kafka.tools.GetOffsetShell as a fallback)
# and kafka-console-consumer.sh on PATH.

set -euo pipefail

if [ "$#" -lt 3 ]; then
    echo "Usage: $0 <bootstrap-servers> <source-topic> <target-topic> [timeout-ms]" >&2
    exit 1
fi

BROKERS="$1"
SRC_TOPIC="$2"
DST_TOPIC="$3"
TIMEOUT_MS="${4:-20000}"

WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT

echo "== Reading source topic offsets: $SRC_TOPIC =="

get_offsets() {
    local topic="$1" time="$2"
    if command -v kafka-get-offsets.sh >/dev/null 2>&1; then
        kafka-get-offsets.sh --bootstrap-server "$BROKERS" --topic "$topic" --time "$time"
    else
        kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list "$BROKERS" --topic "$topic" --time "$time"
    fi
}

# lines look like: topic:partition:offset
get_offsets "$SRC_TOPIC" -2 > "$WORKDIR/src_earliest.txt"
get_offsets "$SRC_TOPIC" -1 > "$WORKDIR/src_latest.txt"

awk -F: '{ earliest[$2]=$3 } END { for (p in earliest) print p, earliest[p] }' "$WORKDIR/src_earliest.txt" \
    | sort -n > "$WORKDIR/earliest_by_partition.txt"
awk -F: '{ latest[$2]=$3 } END { for (p in latest) print p, latest[p] }' "$WORKDIR/src_latest.txt" \
    | sort -n > "$WORKDIR/latest_by_partition.txt"

echo "== Consuming target topic: $DST_TOPIC (headers only, timeout ${TIMEOUT_MS}ms) =="

kafka-console-consumer.sh \
    --bootstrap-server "$BROKERS" \
    --topic "$DST_TOPIC" \
    --from-beginning \
    --timeout-ms "$TIMEOUT_MS" \
    --property print.partition=true \
    --property print.offset=true \
    --property print.headers=true \
    --property print.key=false \
    --property print.value=false \
    > "$WORKDIR/target_raw.txt" 2>/dev/null || true

echo "== Analysing $(wc -l < "$WORKDIR/target_raw.txt") replayed records =="

# For each line, pull the partition and the x-replay-src-offset header value regardless of exact
# field order/separators (these vary a little across Kafka versions).
awk '
{
    line = $0
    p = ""; so = ""

    if (match(line, /Partition:[0-9]+/)) {
        p = substr(line, RSTART + 10, RLENGTH - 10)
    }
    if (match(line, /x-replay-src-offset:[0-9]+/)) {
        m = substr(line, RSTART, RLENGTH)
        split(m, parts, ":")
        so = parts[2]
    }
    if (p == "" || so == "") next

    count[p]++
    key = p SUBSEP so
    if (seen[key]++) dup[p]++
    if (!(p in minso) || so + 0 < minso[p]) minso[p] = so
    if (!(p in maxso) || so + 0 > maxso[p]) maxso[p] = so
    if ((p in prevso) && so + 0 <= prevso[p] + 0) outoforder[p]++
    prevso[p] = so
}
END {
    for (p in count) {
        printf "%s %d %d %d %s %s\n", p, count[p], dup[p]+0, outoforder[p]+0, minso[p], maxso[p]
    }
}' "$WORKDIR/target_raw.txt" > "$WORKDIR/target_by_partition.txt"

echo
printf "%-10s %-10s %-10s %-10s %-20s %-20s %s\n" "PARTITION" "REPLAYED" "DUPLICATES" "OUT-OF-ORDER" "EXPECTED-RANGE" "GOT-RANGE" "RESULT"

FAIL=0
join -a1 -a2 -e MISSING -o 0,1.2,2.2 "$WORKDIR/earliest_by_partition.txt" "$WORKDIR/latest_by_partition.txt" \
    | sort -n | while read -r p earliest latest; do

    read -r _ got_count got_dup got_oo got_min got_max < <(grep "^$p " "$WORKDIR/target_by_partition.txt" || echo "$p 0 0 0 - -")

    expected_count=$((latest - earliest))
    expected_min=$earliest
    expected_max=$((latest - 1))

    result="PASS"
    if [ "$expected_count" -gt 0 ]; then
        [ "$got_min" != "$expected_min" ] && result="FAIL (missing from start)"
        [ "$got_max" != "$expected_max" ] && result="FAIL (missing from end)"
    fi
    [ "$got_count" -ne "$expected_count" ] && result="FAIL (count)"
    [ "$got_oo" -ne 0 ] && result="FAIL (out of order)"
    [ "$got_dup" -ne 0 ] && result="FAIL (duplicates)"

    printf "%-10s %-10s %-10s %-10s %-20s %-20s %s\n" \
        "$p" "$got_count" "$got_dup" "$got_oo" "[$expected_min,$expected_max)" "[$got_min,$got_max]" "$result"

    if [ "$result" != "PASS" ]; then
        echo "FAIL" >> "$WORKDIR/failed"
    fi
done

echo
if [ -f "$WORKDIR/failed" ]; then
    echo "Result: FAIL — see table above"
    exit 1
else
    echo "Result: PASS — every source offset replayed exactly once, in order, per partition"
fi

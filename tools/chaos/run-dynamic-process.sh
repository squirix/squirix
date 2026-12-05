#!/usr/bin/env bash
set -euo pipefail

test_revision=$1
output=/results
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
if [[ ! $test_revision =~ ^[[:xdigit:]]{40}$ ]]; then
    echo "Expected the full checked-out commit SHA." >&2
    exit 1
fi

umask 077
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
    -addext subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1 \
    -addext extendedKeyUsage=serverAuth \
    -keyout "$scratch/localhost.key" -out "$scratch/localhost.crt" 2>"$scratch/openssl.log"
openssl pkcs12 -export -inkey "$scratch/localhost.key" -in "$scratch/localhost.crt" \
    -out "$scratch/localhost.pfx" -passout pass:dynamic-process-test
umask 022
cp "$scratch/localhost.crt" /usr/local/share/ca-certificates/squirix-dynamic-localhost.crt
update-ca-certificates >/dev/null

export SQUIRIX_TEST_SERVER_HOST=/app/server/Squirix.Server.Host.dll
export SQUIRIX_TEST_LOCALHOST_TLS_PFX="$scratch/localhost.pfx"
export SQUIRIX_DYNAMIC_TEST_RESULTS="$output"
export SQUIRIX_RESP_JOIN_PACE_MS=0
export TESTINGPLATFORM_TELEMETRY_OPTOUT=1

printf '{"tested":"%s","runtime":"linux","workload":"dynamic-correctness-rf3-rf5"}\n' "$test_revision" > "$output/revision.json"
dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicProcessTests/(RegisterHandoffKeepsLegalHistory*)|(RespClientRecoversAfterSlotMove*)|(CandidateRestoresMovedSlot*)' \
    --minimum-expected-tests 6 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-handoff.trx

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicMetadataReplacementTests/*' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-metadata-replacement.trx
test -s "$output/rf3-metadata-replacement.json"

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicClockProcessTests/ExpirySurvivesFastLeaderExit*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-clock-expiry.trx

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicDiskProcessTests/ActivatedGroupRecoversAfterDiskLoss*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-active-disk-loss.trx

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicLargeTransferTests/MovesMoreThanClosedSnapshotSize' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-large-transfer.trx
test -s "$output/rf3-large-transfer.json"

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicGenesisProcessTests/ChangedManifestCannotRebootstrap' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-conflicting-genesis.trx

dotnet exec /app/client/Squirix.E2ETests.dll \
    --treenode-filter '/*/*/DynamicPartitionProcessTests/AdmittedLeaderBehindPeerProxy*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-proxy-partition.trx

for rf in 3 5; do
    test -s "$output/rf$rf-clock-expiry.json"
    test -s "$output/rf$rf-active-disk-loss.json"
    test -s "$output/rf$rf-admitted-peer-partition.json"
    prefix="$output/$rf-replicas-handoff"
    test -s "$prefix.fault.json"
    test -s "$output/$rf-replicas-resp-handoff.json"
    test -s "$output/$rf-replicas-joined-follower.json"
    for phase in before-restart after-restart; do
        history="$prefix.history.json"
        if [[ $phase == before-restart ]]; then
            history="$prefix.before-restart.history.json"
        fi
        test -s "$history"
        SQUIRIX_CHAOS_HISTORY="$history" dotnet exec /app/client/Squirix.E2ETests.dll \
            --treenode-filter '/*/*/ProcessChaosTests/SavedHistoryHasLegalOrder' \
            --minimum-expected-tests 1 --zero-tests-policy strict \
            --results-directory "$output" --report-trx --report-trx-filename "dynamic-linux-rf$rf-$phase-replay.trx"
    done
done

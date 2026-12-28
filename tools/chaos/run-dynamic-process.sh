#!/usr/bin/env bash
set -euo pipefail

test_revision=$1
output=/results
if [[ ! $test_revision =~ ^[[:xdigit:]]{40}$ ]]; then
    echo "Expected the full checked-out commit SHA." >&2
    exit 1
fi

export SQUIRIX_TEST_SERVER_HOST=/app/server/Squirix.Server.Host.dll
export SQUIRIX_REQUIRE_LINUX_CHAOS=1
export SQUIRIX_DYNAMIC_TEST_RESULTS="$output"
export SQUIRIX_RESP_JOIN_PACE_MS=0
export TESTINGPLATFORM_TELEMETRY_OPTOUT=1

printf '{"tested":"%s","runtime":"linux","workload":"dynamic-correctness-rf3-rf5"}\n' "$test_revision" > "$output/revision.json"
dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicProcessTests/(RegisterHandoffKeepsLegalHistory*)|(RespClientRecoversAfterRangeMoveRf*)|(CandidateRestoresMovedRangeRf*)' \
    --maximum-parallel-tests 1 --minimum-expected-tests 6 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-handoff.trx

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicMetadataReplacementTests/*' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-metadata-replacement.trx
test -s "$output/rf3-metadata-replacement.json"

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicClockProcessTests/ExpirySurvivesFastLeaderExit*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-clock-expiry.trx

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicDiskProcessTests/ActivatedGroupRecoversAfterDiskLoss*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-active-disk-loss.trx

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicLargeTransferTests/MovesMoreThanClosedSnapshotSize' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-large-transfer.trx
test -s "$output/rf3-large-transfer.json"

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicGenesisProcessTests/ChangedManifestCannotRebootstrap' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-conflicting-genesis.trx

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicGenesisProcessTests/RestartsAtGenesisPublicationBoundaries' \
    --minimum-expected-tests 1 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-genesis-publication.trx

dotnet exec /app/client/Squirix.ChaosTests.dll \
    --treenode-filter '/*/*/DynamicPartitionProcessTests/AdmittedLeaderBehindPeerProxy*' \
    --minimum-expected-tests 2 --zero-tests-policy strict \
    --results-directory "$output" --report-trx --report-trx-filename dynamic-linux-proxy-partition.trx

for rf in 3 5; do
    test -s "$output/rf$rf-clock-expiry.json"
    test -s "$output/rf$rf-active-disk-loss.json"
    test -s "$output/rf$rf-admitted-peer-partition.json"
    prefix="$output/$rf-replicas-handoff"
    test -s "$prefix.fault.json"
    test -s "$prefix.batches.json"
    test -s "$prefix.timing.json"
    test -s "$prefix.restart.json"
    test -s "$output/$rf-replicas-resp-handoff.json"
    test -s "$output/$rf-replicas-joined-follower.json"
    for phase in before-restart after-restart; do
        history="$prefix.history.json"
        if [[ $phase == before-restart ]]; then
            history="$prefix.before-restart.history.json"
        fi
        test -s "$history"
        SQUIRIX_CHAOS_HISTORY="$history" dotnet exec /app/client/Squirix.ChaosTests.dll \
            --treenode-filter '/*/*/ProcessChaosTests/SavedHistoryHasLegalOrder' \
            --minimum-expected-tests 1 --zero-tests-policy strict \
            --results-directory "$output" --report-trx --report-trx-filename "dynamic-linux-rf$rf-$phase-replay.trx"
    done
done

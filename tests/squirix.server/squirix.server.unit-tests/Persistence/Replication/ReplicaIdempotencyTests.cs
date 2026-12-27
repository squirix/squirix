using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Idempotency reservation, retention, and truncation semantics.</summary>
public sealed class ReplicaIdempotencyTests : ServerUnitTestBase
{
    /// <summary>Reservation owns its fingerprint and resolution retains the supplied immutable outcome.</summary>
    [Test]
    public async Task CallerMutationDoesNotCorruptStoredRecord()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        var fingerprint = new byte[] { 1, 2, 3 };
        var outcome = new byte[] { 7, 8, 9 };

        _ = state.Reserve("client", "operation", fingerprint, GroupRecordKind.UserMutation, 1UL, 1UL, GroupReserveKit.Unlogged);
        fingerprint[0] = 0xFF;
        _ = state.TryResolve("client", "operation", outcome, 1UL, 1UL);

        _ = await Assert.That(state.Lookup("client", "operation", [1, 2, 3], out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualAsync<byte>([7, 8, 9], record.OutcomePayload.ToArray());
        _ = await Assert.That(record.OutcomePayload.Equals(new ReadOnlyMemory<byte>(outcome))).IsTrue();
        _ = await Assert.That(record.IsResolved).IsTrue();
    }

    /// <summary>Capacity never evicts an unexpired resolved outcome.</summary>
    [Test]
    public async Task CapacityDoesNotEvictUnexpiredOutcome()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(1, TimeSpan.FromMinutes(5), clock);
        _ = state.Reserve("client", "first", [1], GroupRecordKind.UserMutation, 1UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "first", new byte[] { 2 }, 1UL, 1UL);

        _ = await Assert.That(state.Reserve("client", "second", [3], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.CapacityExceeded);
        clock.Advance(TimeSpan.FromMinutes(6));
        state.Expire();
        _ = await Assert.That(state.Reserve("client", "second", [3], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.Success);
        _ = await Assert.That(state.Lookup("client", "first", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>Replay releases only the matching control pin, never another term or a client mutation.</summary>
    [Test]
    public async Task ControlReplayRequiresExactReservation()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        var fingerprint = new byte[] { 1, 2, 3 };
        _ = state.Reserve("scope", "entry", fingerprint, GroupRecordKind.Control, 4, 2, GroupReserveKit.Unlogged);
        _ = await Assert.That(state.TryReleaseUnresolved("scope", "entry", 4, 3, GroupRecordKind.Control)).IsFalse();
        _ = await Assert.That(state.TryReleaseUnresolved("scope", "entry", 5, 2, GroupRecordKind.Control)).IsFalse();
        _ = await Assert.That(state.HasUnresolvedThrough(4)).IsTrue();
        _ = await Assert.That(state.TryReleaseUnresolved("scope", "entry", 4, 2, GroupRecordKind.Control)).IsTrue();
        _ = await Assert.That(state.HasUnresolvedThrough(4)).IsFalse();
        _ = state.Reserve("scope", "entry", fingerprint, GroupRecordKind.UserMutation, 4, 2, GroupReserveKit.Unlogged);
        _ = await Assert.That(state.TryReleaseUnresolved("scope", "entry", 4, 2, GroupRecordKind.Control)).IsFalse();
        _ = await Assert.That(state.HasUnresolvedThrough(4)).IsTrue();
    }

    /// <summary>A pin that answers no retry takes no capacity from a client operation, before or after it is dropped.</summary>
    /// <param name="leaderTerm">Whether the exempt pin is a leader-term no-op rather than an expiration.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExemptPinLeavesCapacityToClient(bool leaderTerm)
    {
        var state = new GroupIdempotencyState(1, TimeSpan.FromHours(1), new FakeTimeProvider(DateTimeOffset.UtcNow));
        _ = state.Reserve("system", "exempt", [1], leaderTerm ? GroupRecordKind.LeaderTerm : GroupRecordKind.Expiration, 1UL, 1UL, GroupReserveKit.Unlogged);

        var admitted = state.Reserve("client", "first", [2], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged);
        var dropped = state.TryResolve("system", "exempt", new byte[] { 3 }, 1UL, 1UL);
        var refused = state.Reserve("client", "second", [4], GroupRecordKind.UserMutation, 3UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.ReleaseFromIndex(2UL);
        var readmitted = state.Reserve("client", "second", [4], GroupRecordKind.UserMutation, 2UL, 2UL, GroupReserveKit.Unlogged);

        _ = await Assert.That(admitted).IsEqualTo(GroupIdempotencyReserveResult.Success);
        _ = await Assert.That(dropped).IsTrue();
        _ = await Assert.That(refused).IsEqualTo(GroupIdempotencyReserveResult.CapacityExceeded);
        _ = await Assert.That(readmitted).IsEqualTo(GroupIdempotencyReserveResult.Success);
    }

    /// <summary>An expiration tombstone is pinned past the capacity while in flight and leaves no outcome once it resolves.</summary>
    [Test]
    public async Task ExpirationBypassesCapacity()
    {
        var state = new GroupIdempotencyState(1, TimeSpan.FromHours(1), new FakeTimeProvider(DateTimeOffset.UtcNow));
        _ = state.Reserve("client", "first", [1], GroupRecordKind.UserMutation, 1UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "first", new byte[] { 2 }, 1UL, 1UL);

        var reserved = state.Reserve("expire", "tombstone", [3], GroupRecordKind.Expiration, 2UL, 1UL, GroupReserveKit.Unlogged);
        var pinned = state.HasUnresolvedThrough(2UL);
        var resolved = state.TryResolve("expire", "tombstone", new byte[] { 4 }, 2UL, 1UL);

        _ = await Assert.That(reserved).IsEqualTo(GroupIdempotencyReserveResult.Success);
        _ = await Assert.That(pinned).IsTrue();
        _ = await Assert.That(resolved).IsTrue();
        _ = await Assert.That(state.Lookup("expire", "tombstone", [3], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(state.HasUnresolvedThrough(2UL)).IsFalse();
        _ = await Assert.That(state.ExportResolved(out _).Count).IsEqualTo(1);
    }

    /// <summary>An expiration outcome is neither restored by a rebuild nor kept by a follower apply, which drops its pin.</summary>
    [Test]
    public async Task ExpirationOutcomeIsNeverRetained()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), new FakeTimeProvider(DateTimeOffset.UtcNow));
        var expiration = new GroupIdempotencyRecord(
            "expire",
            "tombstone",
            new byte[] { 1 },
            new byte[] { 2 },
            GroupRecordKind.Expiration,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            3UL,
            1UL);
        _ = state.Reserve("expire", "tombstone", [1], GroupRecordKind.Expiration, 3UL, 1UL, GroupReserveKit.Logged);

        var restored = state.RestoreOutcome(in expiration, TimeSpan.Zero);
        state.MarkOutcomesRebuilt();
        state.RecordCommittedOutcome(in expiration);

        _ = await Assert.That(restored).IsEqualTo(GroupOutcomeRestoreResult.Expired);
        _ = await Assert.That(state.Lookup("expire", "tombstone", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(state.HasUnresolvedThrough(3UL)).IsFalse();
    }

    /// <summary>Re-reserving the same fingerprint at new coordinates refreshes them so the record can resolve and later expire.</summary>
    [Test]
    public async Task ReReserveAtNewIndexThenResolves()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(1, TimeSpan.FromHours(1), clock);

        // First reservation pins the only capacity slot at (4, 2).
        _ = await Assert.That(state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 4UL, 2UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.Success);

        // The operation is re-appended at new coordinates; the record must track them, not keep stale (4, 2).
        _ = await Assert.That(state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 10UL, 3UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.Success);

        // TryResolve against the new coordinates must succeed (previously failed on the stale coordinates).
        _ = await Assert.That(state.TryResolve("client", "operation", new byte[] { 7, 8 }, 10UL, 3UL)).IsTrue();
        _ = await Assert.That(state.Lookup("client", "operation", [1], out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualAsync<byte>([7, 8], record.OutcomePayload.ToArray());

        // The resolved record no longer stays unresolved forever; after retention it expires and frees the slot.
        clock.Advance(TimeSpan.FromHours(2));
        state.Expire();
        _ = await Assert.That(state.Lookup("client", "operation", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);

        _ = await Assert.That(state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 20UL, 4UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.Success);
    }

    /// <summary>Repeated resolution with identical coordinates fails and keeps the original outcome and resolution timestamp.</summary>
    [Test]
    public async Task RepeatedResolveKeepsOriginalOutcome()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), clock);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 4UL, 2UL, GroupReserveKit.Unlogged);

        _ = await Assert.That(state.TryResolve("client", "operation", new byte[] { 7, 8 }, 4UL, 2UL)).IsTrue();
        var resolvedUtc = clock.GetUtcNow().UtcDateTime;

        // The second resolution attempt at the same coordinates must fail without touching the durable outcome.
        clock.Advance(TimeSpan.FromMinutes(5));
        _ = await Assert.That(state.TryResolve("client", "operation", new byte[] { 9 }, 4UL, 2UL)).IsFalse();

        _ = await Assert.That(state.Lookup("client", "operation", [1], out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualAsync<byte>([7, 8], record.OutcomePayload.ToArray());
        _ = await Assert.That(record.ResolvedUtc).IsEqualTo(resolvedUtc);
    }

    /// <summary>Re-reserving a resolved record at new coordinates must not refresh them; the original outcome stays authoritative.</summary>
    [Test]
    public async Task ResolvedRecordIgnoresReReservation()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 4UL, 2UL, GroupReserveKit.Unlogged);
        _ = await Assert.That(state.TryResolve("client", "operation", new byte[] { 7, 8 }, 4UL, 2UL)).IsTrue();

        // Re-reserving the same fingerprint at new coordinates must succeed without touching the resolved record's coordinates.
        _ = await Assert.That(state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 10UL, 3UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.Success);

        // TryResolve against the new coordinates must fail because the record never moved there.
        _ = await Assert.That(state.TryResolve("client", "operation", new byte[] { 9 }, 10UL, 3UL)).IsFalse();
        _ = await Assert.That(state.Lookup("client", "operation", [1], out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(record.LogIndex).IsEqualTo(4UL);
        _ = await Assert.That(record.Term).IsEqualTo(2UL);
        await SequenceAssert.EqualAsync<byte>([7, 8], record.OutcomePayload.ToArray());
    }

    /// <summary>Expired snapshot outcomes are filtered at restore and do not cause capacity refusal.</summary>
    [Test]
    public async Task RestoreFromSnapshotDropsExpiredRecords()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(2, TimeSpan.FromHours(1), clock);
        var now = clock.GetUtcNow().UtcDateTime;
        var fresh1 = new GroupIdempotencyRecord("client", "fresh1", new byte[] { 1 }, new byte[] { 11 }, GroupRecordKind.UserMutation, now, now, 1UL, 1UL);
        var fresh2 = new GroupIdempotencyRecord("client", "fresh2", new byte[] { 2 }, new byte[] { 20 }, GroupRecordKind.UserMutation, now, now, 2UL, 1UL);
        var time = now - TimeSpan.FromHours(2);
        var expired = new GroupIdempotencyRecord("client", "expired", new byte[] { 3 }, new byte[] { 30 }, GroupRecordKind.UserMutation, time, time, 3UL, 1UL);

        // Two live outcomes fit capacity 2; the third is past retention and must be dropped rather than refused.
        state.RestoreFromSnapshot(new[] { fresh1, fresh2, expired }, now, []);

        _ = await Assert.That(state.Lookup("client", "fresh1", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(state.Lookup("client", "fresh2", [2], out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(state.Lookup("client", "expired", [3], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>RestoreFromSnapshot keeps every committed outcome past the configured capacity, which bounds new reservations only.</summary>
    [Test]
    public async Task RestoreKeepsOutcomesPastCapacity()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(2, TimeSpan.FromHours(1), clock);
        var now = clock.GetUtcNow().UtcDateTime;
        var record1 = new GroupIdempotencyRecord("client", "op1", new byte[] { 1 }, new byte[] { 11 }, GroupRecordKind.UserMutation, now, now, 1UL, 1UL);
        var record2 = new GroupIdempotencyRecord("client", "op2", new byte[] { 2 }, new byte[] { 20 }, GroupRecordKind.UserMutation, now, now, 2UL, 1UL);
        var record3 = new GroupIdempotencyRecord("client", "op3", new byte[] { 3 }, new byte[] { 30 }, GroupRecordKind.UserMutation, now, now, 3UL, 1UL);

        state.RestoreFromSnapshot([record1, record2, record3], now, []);

        _ = await Assert.That(state.Lookup("client", "op1", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(state.Lookup("client", "op3", [3], out _)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(state.Reserve("client", "op4", [4], GroupRecordKind.UserMutation, 4UL, 1UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.CapacityExceeded);
    }

    /// <summary>RestoreFromSnapshot rejects unresolved records that violate the snapshot contract.</summary>
    [Test]
    public void RestoreRejectsUnresolvedRecords()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        var memory = ReadOnlyMemory<byte>.Empty;
        var unresolved = new GroupIdempotencyRecord("client", "unresolved", new byte[] { 1 }, memory, GroupRecordKind.UserMutation, DateTime.UnixEpoch, null, 1UL, 1UL);

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, unresolved, static (s, record) => { s.RestoreFromSnapshot(new[] { record }, DateTime.UnixEpoch, []); });
    }

    /// <summary>RestoreFromSnapshot preserves a retained record when its key duplicates a snapshot outcome.</summary>
    /// <param name="contiguous">Whether to restore with interval bounds.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RestoreRetainedDuplicateWins(bool contiguous)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), clock);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "operation", new byte[] { 9 }, 2UL, 1UL);

        // A current, non-expired outcome so the restore keeps the snapshot duplicate, and the test
        // genuinely exercises retained-record precedence rather than relying on the snapshot record expiring.
        var time = clock.GetUtcNow().UtcDateTime;
        var record = new GroupIdempotencyRecord("client", "operation", new byte[] { 1 }, new byte[] { 3 }, GroupRecordKind.UserMutation, time, time, 1UL, 1UL);

        var snapshotRecords = new[] { record };
        var retainedIndexes = new[] { 2UL };
        if (contiguous)
            state.RestoreFromSnapshot(snapshotRecords, time, 1UL, 2UL);
        else
            state.RestoreFromSnapshot(snapshotRecords, time, retainedIndexes);

        _ = await Assert.That(state.Lookup("client", "operation", [1], out var restored)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(restored.OutcomePayload.Span is [9]).IsTrue();
        _ = await Assert.That(restored.LogIndex).IsEqualTo(2UL);
    }

    /// <summary>The retained interval excludes the snapshot boundary and includes its last index without overflowing.</summary>
    /// <param name="boundary">The exclusive lower bound.</param>
    /// <param name="lastIndex">The inclusive upper bound.</param>
    /// <param name="index">The stored record index.</param>
    /// <param name="retained">Whether the record must survive.</param>
    [Test]
    [Arguments(2UL, 4UL, 2UL, false)]
    [Arguments(2UL, 4UL, 3UL, true)]
    [Arguments(2UL, 4UL, 4UL, true)]
    [Arguments(2UL, 4UL, 5UL, false)]
    [Arguments(4UL, 4UL, 4UL, false)]
    [Arguments(0UL, ulong.MaxValue, ulong.MaxValue, true)]
    [Arguments(ulong.MaxValue, ulong.MaxValue, ulong.MaxValue, false)]
    public async Task RestoreRetainedRangeHonorsBounds(ulong boundary, ulong lastIndex, ulong index, bool retained)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), clock);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, index, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "operation", new byte[] { 9 }, index, 1UL);

        state.RestoreFromSnapshot([], clock.GetUtcNow().UtcDateTime, boundary, lastIndex);

        var lookup = state.Lookup("client", "operation", [1], out var restored);
        _ = await Assert.That(lookup == GroupIdempotencyLookup.Found).IsEqualTo(retained);
        if (retained)
        {
            _ = await Assert.That(restored.LogIndex).IsEqualTo(index);
            _ = await Assert.That(restored.OutcomePayload.Span is [9]).IsTrue();
        }
    }

    /// <summary>An outcome rebuilt from the log never replaces a retained identity, such as a pinned tail entry.</summary>
    [Test]
    public async Task RestoredOutcomeKeepsRetainedIdentity()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged);

        var restored = state.RestoreOutcome(Outcome("operation", 1UL), TimeSpan.Zero);

        _ = await Assert.That(restored).IsEqualTo(GroupOutcomeRestoreResult.Retained);
        _ = await Assert.That(state.Lookup("client", "operation", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
    }

    /// <summary>An outcome rebuilt from the log is skipped once it is past retention or the store is full, and kept for the rest of its window otherwise.</summary>
    [Test]
    public async Task RestoredOutcomeRespectsWindow()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var state = new GroupIdempotencyState(1, TimeSpan.FromHours(1), clock);

        var expired = state.RestoreOutcome(Outcome("expired", 1UL), TimeSpan.FromHours(1));
        var kept = state.RestoreOutcome(Outcome("kept", 2UL), TimeSpan.FromMinutes(50));
        var full = state.RestoreOutcome(Outcome("full", 1UL), TimeSpan.Zero);
        clock.Advance(TimeSpan.FromMinutes(10));
        var aged = state.Lookup("client", "kept", [1], out _);

        _ = await Assert.That(expired).IsEqualTo(GroupOutcomeRestoreResult.Expired);
        _ = await Assert.That(kept).IsEqualTo(GroupOutcomeRestoreResult.Restored);
        _ = await Assert.That(full).IsEqualTo(GroupOutcomeRestoreResult.Full);
        _ = await Assert.That(aged).IsEqualTo(GroupIdempotencyLookup.Miss);
    }

    /// <summary>Matching operation identity returns the outcome, and a changed fingerprint is rejected.</summary>
    [Test]
    public async Task SameOperationResolvesOrRejects()
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        _ = state.Reserve("client", "operation", [1], GroupRecordKind.UserMutation, 4UL, 2UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "operation", new byte[] { 7, 8 }, 4UL, 2UL);

        _ = await Assert.That(state.Lookup("client", "operation", [1], out var record)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualAsync<byte>([7, 8], record.OutcomePayload.ToArray());
        _ = await Assert.That(state.Lookup("client", "operation", [2], out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);

        // Re-reserving the same identity with a differing fingerprint must be rejected rather than treated as idempotent.
        _ = await Assert.That(state.Reserve("client", "operation", [2], GroupRecordKind.UserMutation, 4UL, 2UL, GroupReserveKit.Unlogged))
                        .IsEqualTo(GroupIdempotencyReserveResult.FingerprintMismatch);
    }

    /// <summary>Durable tail truncation releases reservations carried by the removed indexes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TruncationReleasesPendingOnUpdate(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-replica-idempotency-truncate");
        var faults = new ArmableFlushFaultHooks(static () => new IOException("simulated failure after durable truncate."));

        await using var log = new FollowerLog(dir, "grp-idempotency", GroupComposition.Create("grp-idempotency"), NullLogger<FollowerLog>.Instance, faults, TimeProvider.System);
        await log.OpenSeededAsync(cancellationToken);
        _ = await log.AppendAsync(Append(1UL, 1UL, "a"), cancellationToken);
        _ = await log.AppendAsync(Append(2UL, 1UL, "old"), cancellationToken);
        _ = await log.AdvanceCommitAsync(1UL, cancellationToken);
        _ = log.Idempotency.Reserve("client", "pending", [1], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged);
        faults.Arm();

        var replacement = Append(2UL, 2UL, "new");
        var appendTask = log.AppendAsync(replacement, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(appendTask, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(log.Idempotency.Lookup("client", "pending", [1], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        return;

        /*
         * The declared predecessor term stays 1 so a term-2 entry at index 2 conflicts with the term-1 predecessor and
         * reaches the truncation path. Do not replace this with FollowerFoundationScenario.Append, which derives the
         * predecessor term from the entry term and would be refused with LogMismatch.
         */
        static FollowerLogAppendRequest Append(ulong index, ulong term, string payload)
        {
            return new FollowerLogAppendRequest(
                "leader",
                term,
                index - 1UL,
                index == 1UL ? 0UL : 1UL,
                0UL,
                ReadOnlyMemory<FollowerLogEntry>.Of(new FollowerLogEntry(index, term, Encoding.UTF8.GetBytes(payload))));
        }
    }

    /// <summary>
    /// An unresolved record counts for every index at or above its journal index and for none below it; resolved records never count,
    /// and a record stops counting once it resolves.
    /// </summary>
    /// <param name="kindName">The record kind of the unresolved reservation.</param>
    [Test]
    [Arguments(nameof(GroupRecordKind.UserMutation))]
    [Arguments(nameof(GroupRecordKind.Expiration))]
    [Arguments(nameof(GroupRecordKind.LeaderTerm))]
    public async Task UnresolvedThroughBoundaries(string kindName)
    {
        var state = new GroupIdempotencyState(4, TimeSpan.FromHours(1), TimeProvider.System);
        _ = state.Reserve("client", "resolved", [1], GroupRecordKind.UserMutation, 2UL, 1UL, GroupReserveKit.Unlogged);
        _ = state.TryResolve("client", "resolved", new byte[] { 2 }, 2UL, 1UL);
        var kind = Enum.Parse<GroupRecordKind>(kindName);
        _ = state.Reserve("client", "in-flight", [3], kind, 5UL, 1UL, GroupReserveKit.Unlogged);

        _ = await Assert.That(state.HasUnresolvedThrough(0UL)).IsFalse();
        _ = await Assert.That(state.HasUnresolvedThrough(4UL)).IsFalse();
        _ = await Assert.That(state.HasUnresolvedThrough(5UL)).IsTrue();
        _ = await Assert.That(state.HasUnresolvedThrough(ulong.MaxValue)).IsTrue();

        _ = state.TryResolve("client", "in-flight", new byte[] { 4 }, 5UL, 1UL);

        _ = await Assert.That(state.HasUnresolvedThrough(ulong.MaxValue)).IsFalse();
    }

    private static GroupIdempotencyRecord Outcome(string operationId, ulong logIndex) => new(
        "client",
        operationId,
        new byte[] { 1 },
        new byte[] { 200 },
        GroupRecordKind.UserMutation,
        DateTime.UnixEpoch,
        DateTime.UnixEpoch,
        logIndex,
        1UL);
}

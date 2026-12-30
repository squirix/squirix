using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Recovery replay of mutation journal frames: every cache-entry frame is a put of the whole entry or a remove.</summary>
[Immutable]
public sealed class ServiceRecoveryMutationReplayTests : DisposableServerUnitTestBase
{
    /// <summary>Replay must skip Put entries whose absolute expiration has already passed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ExpiredPutIsSkippedDuringReplay(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-expired-put");
        var expired = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "gone", new NodeCacheEntry<object?> { Value = "x", ExpiresUtc = DateTime.UtcNow.AddMinutes(-5) });
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), expired);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 2 }, cancellationToken);

        await RunRecoveryAsync(scenario, cancellationToken);

        _ = await Assert.That(scenario.Cache.GetValue(CacheKey.Default("gone"), cancellationToken).Found).IsFalse();
    }

    /// <summary>Replays the eviction even after the replacement entry's deadline has passed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ExpiredReplacementStillRemovesEvictedKey(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-expired-replacement");
        var victim = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "victim", "old");
        var expired = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "replacement", new NodeCacheEntry<object?> { Value = "new", ExpiresUtc = DateTime.UtcNow.AddMinutes(-5) });
        expired.EvictedKey = victim.Key.Key;
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), victim, expired);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 3 }, cancellationToken);

        await RunRecoveryAsync(scenario, cancellationToken);

        _ = await Assert.That(scenario.Cache.GetValue(victim.Key, cancellationToken).Found).IsFalse();
        _ = await Assert.That(scenario.Cache.GetValue(expired.Key, cancellationToken).Found).IsFalse();
    }

    /// <summary>A put of a live entry, followed by a put whose deadline passed for the same key, replays as an absent key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FuturePutThenPastPutDropsKey(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-future-then-past");
        var future = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "a", new NodeCacheEntry<object?> { Value = "old", ExpiresUtc = DateTime.UtcNow.AddHours(1) });
        var past = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "a", new NodeCacheEntry<object?> { Value = "new", ExpiresUtc = DateTime.UtcNow.AddMinutes(-5) });
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), future, past);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 3 }, cancellationToken);

        await RunRecoveryAsync(scenario, cancellationToken);

        _ = await Assert.That(scenario.Cache.GetValue(CacheKey.Default("a"), cancellationToken).Found).IsFalse();
    }

    /// <summary>Relative deadlines and trailing entry bytes must fail WAL replay.</summary>
    /// <param name="relative">Use a relative TTL instead of extra bytes.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RejectsInvalidEntry(bool relative, CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-invalid-entry");
        var put = BinaryJournalTestSegmentWriter.BuildInvalidPut(relative);
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), put);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 2 }, cancellationToken);

        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            RunRecoveryAsync(scenario, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(error.Message).Contains("undecodable entry payload", StringComparison.Ordinal);
    }

    /// <summary>A segment written with an earlier file format version fails recovery loudly and is left untouched.</summary>
    /// <param name="version">The file format version of the segment header.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Arguments(6)]
    public async Task OldFormatVersionFailsRecovery(int version, CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-old-version");
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "a", "v"));
        var path = BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1);
        BinaryJournalTestSegmentWriter.SetHeaderVersion(path, Convert.ToByte(version));
        var lengthBefore = new FileInfo(path).Length;
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 2 }, cancellationToken);

        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            RunRecoveryAsync(scenario, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(failure.Message).Contains("Unsupported WAL segment signature or version", StringComparison.Ordinal);
        _ = await Assert.That(new FileInfo(path).Length).IsEqualTo(lengthBefore);
    }

    /// <summary>A put whose deadline passed, followed by a put of a live entry for the same key, replays as the live entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PastPutThenFuturePutKeepsFutureEntry(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-past-then-future");
        var deadline = DateTime.UtcNow.AddHours(1);
        var past = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "a", new NodeCacheEntry<object?> { Value = "old", ExpiresUtc = DateTime.UtcNow.AddMinutes(-5) });
        var future = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "a", new NodeCacheEntry<object?> { Value = "new", ExpiresUtc = deadline });
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), past, future);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 3 }, cancellationToken);

        await RunRecoveryAsync(scenario, cancellationToken);

        var entry = await Assert.That(scenario.Cache.GetEntry(CacheKey.Default("a"), cancellationToken)).IsNotNull();
        _ = await Assert.That(entry.Value).IsEqualTo("new");
        _ = await Assert.That(entry.ExpiresUtc!.Value.Ticks).IsEqualTo(deadline.Ticks);
    }

    /// <summary>Replay must apply Put and Remove in order, leaving only the keys the last frame of which is a live put.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplayAppliesMutationOpsInOrder(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-mutations");
        var put = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "a", "v");
        var extended = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "a", new NodeCacheEntry<object?> { Value = "v", ExpiresUtc = DateTime.UtcNow.AddHours(1) });
        var persistent = BinaryJournalTestSegmentWriter.BuildPutRecord(3UL, "a", "v");
        var remove = BinaryJournalTestSegmentWriter.BuildRemoveRecord(4UL, "a");
        var putB = BinaryJournalTestSegmentWriter.BuildPutRecord(5UL, "b", "vb");
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), put, extended, persistent, remove, putB);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 6 }, cancellationToken);

        await RunRecoveryAsync(scenario, cancellationToken);

        _ = await Assert.That(scenario.Cache.GetValue(CacheKey.Default("a"), cancellationToken).Found).IsFalse();
        var b = scenario.Cache.GetValue(CacheKey.Default("b"), cancellationToken);
        _ = await Assert.That(b.Found).IsTrue();
        _ = await Assert.That(b.Value).IsEqualTo("vb");
    }

    /// <summary>Startup preparation of the active segment rejects the previous file format version instead of truncating the file.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StartupScanKeepsOldFormatSegment(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-startup-old-version");
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1), BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "a", "v"));
        var path = BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 1);
        BinaryJournalTestSegmentWriter.SetHeaderVersion(path, 1);
        var lengthBefore = new FileInfo(path).Length;
        var manifest = new State { CurrentJournal = 1, NextSequence = 2 };
        var persistence = new PersistenceOptions { DataDir = scenario.DataDir, JournalMaxSegmentMb = 16 };

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (manifest, persistence),
            static state => JournalCoordinatorFactory.PrepareHosted(state.persistence, state.manifest, [], CancellationToken.None));

        _ = await Assert.That(new FileInfo(path).Length).IsEqualTo(lengthBefore);
        await scenario.Ledger.WriteAsync(manifest, cancellationToken);
    }

    /// <summary>An unassigned frame followed by a valid frame fails recovery instead of being skipped.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnassignedOpcodeBeforeValidFrameFails(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-unassigned-then-valid");
        var valid = BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "b", "vb");
        await WalTestJournal.WriteUnknownOpcodeAsync(scenario.DataDir, 10, cancellationToken, valid);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 3 }, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            RunRecoveryAsync(scenario, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>A frame carrying an unassigned opcode fails recovery instead of being skipped.</summary>
    /// <param name="opcodeWire">The unassigned raw opcode byte.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Arguments(6)]
    [Arguments(8)]
    [Arguments(9)]
    [Arguments(10)]
    [Arguments(255)]
    public async Task UnassignedOpcodeFailsRecovery(int opcodeWire, CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-unassigned-opcode");
        await WalTestJournal.WriteUnknownOpcodeAsync(scenario.DataDir, Convert.ToByte(opcodeWire), cancellationToken);
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 2 }, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            RunRecoveryAsync(scenario, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>An unassigned frame in a segment that is not the last one fails recovery.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnassignedOpcodeInEarlierSegmentFails(CancellationToken cancellationToken)
    {
        using var scenario = RecoveryScenarioBuilder.Create("squirix-recovery-unassigned-earlier-segment");
        await WalTestJournal.WriteUnknownOpcodeAsync(scenario.DataDir, 9, cancellationToken);
        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(scenario.DataDir, 2), BinaryJournalTestSegmentWriter.BuildPutRecord(2UL, "b", "vb"));
        await scenario.Ledger.WriteAsync(new State { CurrentJournal = 2, NextSequence = 3 }, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            RunRecoveryAsync(scenario, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    private static async Task RunRecoveryAsync(RecoveryScenarioBuilder scenario, CancellationToken cancellationToken)
    {
        var persistence = new PersistenceOptions { DataDir = scenario.DataDir, JournalMaxSegmentMb = 16 };
        var reader = StoreFactory.CreateReader();
        var recoveryDependencies = new RecoveryDependencies<object?>(persistence, scenario.Ledger, scenario.Cache, new AsyncManualResetEvent(true), reader, TimeProvider.System);
        var recovery = new RecoveryService<object?>(new RecoveryOptions { BlockOnStart = true }, NullLogger<RecoveryService<object?>>.Instance, recoveryDependencies)
        {
            Wal = await WalTestJournal.PrepareAsync(persistence, scenario.Ledger, cancellationToken),
        };
        await recovery.StartAsync(cancellationToken);
    }
}

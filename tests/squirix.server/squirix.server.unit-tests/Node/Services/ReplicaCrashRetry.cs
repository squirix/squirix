using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Retries a committed add against the same owner log after an unacknowledged process exit.</summary>
internal static class ReplicaCrashRetry
{
    internal static async Task<string> RestartAsync(string data, bool second, CancellationToken token)
    {
        var kit = new JournalReplayKit(data);
        var memory = await kit.RecoverAsync<StoredValue>(TimeProvider.System, token);
        var entry = await Assert.That(memory.GetEntry(CacheKey.Default("replicated"), token)).IsNotNull();
        _ = await Assert.That(entry.Value.Memory.Span.SequenceEqual("v"u8)).IsTrue();
        _ = await Assert.That(memory.GetEntry(CacheKey.Default("probe"), token) != null).IsEqualTo(second);
        using var ledger = new Ledger(kit.Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(kit.Persistence, ledger, TimeProvider.System, token);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(second ? 4UL : 2UL);
        await RunAsync(data, journal, memory, null, token);
        _ = await Assert.That(memory.GetEntry(CacheKey.Default("replicated"), token)?.Version).IsEqualTo(entry.Version);
        if (!second)
            await journal.AppendPutAsync(CacheKey.Default("probe"), JournalEntryPayloadKit.EncodePut("restart"), token);

        return "replicated";
    }

    internal static async Task RunAsync(string data, WalCoordinator journal, ICacheOwner<StoredValue> memory, Action? interrupt, CancellationToken token)
    {
        const string identity = "0123456789abcdef0123456789abcdef";
        var directory = Directory.CreateDirectory(Path.Join(data, "owner")).FullName;
        await using var registry = await ReplicaOwnerTestKit.OpenRegistryAsync(directory, token);
        await using var committer = ReplicaOwnerTestKit.CreateCommitter(
            registry,
            new ReplicaOwnerTestKit.ScriptedGateway(),
            new JournalLoggingCacheDecorator<StoredValue>(new RequestCacheAdapter<StoredValue>(memory), WalTestJournal.Executor(journal), TimeProvider.System, memory.RawReader),
            NullLogger<ReplicaGroupCommitter>.Instance);
        var before = await ReplicaOwnerTestKit.StatusAsync(registry, token);
        if (interrupt == null)
        {
            // A crash can leave the durable applied index behind the group commit.
            // Account for recovery before measuring the effect of the client retry.
            _ = await Assert.That(registry.TryGetLog("n1", out var log)).IsTrue();
            var start = journal.NextSequence;
            await committer.Applier.CatchUpAsync(log!, before.LastAppliedIndex, before.CommitIndex, token);
            await journal.AwaitDurabilityCommitAsync(token);
            var pending = before.CommitIndex - before.LastAppliedIndex;
            _ = await Assert.That(pending).IsEqualTo(start == 2 ? 1UL : 0UL);
            _ = await Assert.That(journal.NextSequence).IsEqualTo(start + pending);
            await committer.FlushAppliedAsync(journal, token);
            var recovered = await ReplicaOwnerTestKit.StatusAsync(registry, token);
            _ = await Assert.That(recovered.LastAppliedIndex).IsEqualTo(before.CommitIndex);
        }

        var sequence = journal.NextSequence;
        var added = await committer.CommitTryAddAsync(identity, "default", "replicated", ReplicaOwnerTestKit.Entry("v"), token);
        _ = await Assert.That(added).IsTrue();
        await journal.AwaitDurabilityCommitAsync(token);
        var after = await ReplicaOwnerTestKit.StatusAsync(registry, token);
        if (interrupt != null)
        {
            _ = await Assert.That(after.CommitIndex).IsGreaterThan(before.CommitIndex);
            _ = await Assert.That(journal.NextSequence).IsEqualTo(sequence + 1);
            interrupt();
            return;
        }

        _ = await Assert.That(after.LastLogIndex).IsEqualTo(before.LastLogIndex);
        _ = await Assert.That(after.CommitIndex).IsEqualTo(before.CommitIndex);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(sequence);
    }
}

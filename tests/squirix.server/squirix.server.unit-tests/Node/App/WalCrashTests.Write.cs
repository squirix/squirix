using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Node.Services;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Node.App;

public sealed partial class WalCrashTests
{
    private static readonly DateTime Deadline = new DateTime(2099, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddTicks(1);

    private static async Task InterruptSessionAsync(string data, Stage stage, CancellationToken token)
    {
        using var writer = new InterruptedWriter();
        await SessionWal.InterruptAsync(data, writer, () => writer.Arm(stage), token);
    }

    private static async Task InterruptCapacityAsync(string data, CancellationToken token)
    {
        var options = new JournalReplayKit(data).Persistence;
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var device = new InterruptedWriter();
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, ledger, device, NullLoggerFactory.Instance, TimeProvider.System, token);
        using var payloads = CapacityWriteTests.Storage(data);
        var memory = CapacityWriteTests.Owner(payloads, ReplacementPolicy.Lfu);
        var cache = CapacityWriteTests.Writes(journal, memory);
        var victim = CacheKey.Default("victim");
        var replacement = CapacityWriteTests.Peer(payloads.BackingStore!, memory, victim, victim.Namespace);

        // Protect the oldest key with an unjournaled read. Reselecting from the WAL prefix would evict the anchor.
        var anchor = CacheKey.Default("anchor");
        await CapacityWriteTests.PutAsync(cache, anchor, 2, token);
        await CapacityWriteTests.PutAsync(cache, victim, 1, token);
        _ = await Assert.That((await cache.GetValueAsync(anchor, token)).Found).IsTrue();
        device.Arm(Stage.CapacityBeforeApply);
        await CapacityWriteTests.PutAsync(cache, replacement, 3, token);
    }

    private static async Task<string> RecoverCapacityAsync(string data, JournalReplayKit kit, bool second, CancellationToken token)
    {
        var cache = await kit.RecoverIntoAsync(CapacityWriteTests.EmptyOwner(), TimeProvider.System, token);
        var victim = CacheKey.Default("victim");
        var probe = new CacheKey("independent", "probe");
        using var records = WalTestJournal.Replay(data, token).GetEnumerator();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(CacheKey.Default("anchor"));
        _ = await Assert.That(records.Current.EvictedKey).IsNull();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        _ = await Assert.That(records.Current.Key).IsEqualTo(victim);
        _ = await Assert.That(records.Current.EvictedKey).IsNull();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        var replacement = records.Current.Key;
        _ = await Assert.That(records.Current.EvictedKey).IsEqualTo(victim.Key);
        if (second)
        {
            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Key).IsEqualTo(probe);
            _ = await Assert.That(records.Current.EvictedKey).IsNull();
        }

        _ = await Assert.That(records.MoveNext()).IsFalse();
        _ = await Assert.That(cache.GetEntry(victim, token)).IsNull();
        _ = await Assert.That(cache.GetEntry(CacheKey.Default("anchor"), token)?.Value.Integer).IsEqualTo(2L);
        _ = await Assert.That(cache.GetEntry(replacement, token)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That(cache.GetEntry(probe, token)?.Value.Integer).IsEqualTo(second ? 4L : null);
        _ = await Assert.That(cache.EntryCount).IsEqualTo(second ? 3 : 2);
        using var ledger = new Ledger(kit.Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(kit.Persistence, ledger, TimeProvider.System, token);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(second ? 5UL : 4UL);
        if (!second)
            await journal.AppendPutAsync(probe, JournalEntryPayloadKit.Encode(new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(4), 1)), token);

        return replacement.Key;
    }

    private static async Task InterruptWriteAsync(string data, Stage stage, CancellationToken token)
    {
        var options = new JournalReplayKit(data).Persistence;
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var device = new InterruptedWriter();
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, ledger, device, NullLoggerFactory.Instance, TimeProvider.System, token);
        if (stage == Stage.LostReplicaReply)
            await ReplicaCrashRetry.RunAsync(data, journal, TestCache.CreateStoredValue(TimeProvider.System), static () => Park(Stage.LostReplicaReply), token);

        var victim = CacheKey.Default("victim");
        var key = CacheKey.Default("replacement");
        await journal.AppendPutAsync(CacheKey.Default("anchor"), JournalEntryPayloadKit.EncodePut("ack"), token);
        await journal.AppendPutAsync(victim, JournalEntryPayloadKit.EncodePut("old"), token);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(3UL);

        if (stage == Stage.BeforeTake)
        {
            journal.InFlightApplyGate.Close();
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
            var pending = journal.AppendPutAsync(key, JournalEntryPayloadKit.EncodePut("cancelled"), cancel.Token).AsTask();
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            await cancel.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            var blocked = journal.AppendPutAsync(key, JournalEntryPayloadKit.EncodePut("waiting"), token);
            _ = await Assert.That(blocked.IsCompleted).IsFalse();
            Park(stage);
            await blocked;
        }

        var memory = TestCache.Create<string>(TimeProvider.System);
        await memory.InsertRecoveryAsync(victim, new NodeCacheEntry<string>("old"), token);
        var entry = new NodeCacheEntry<string>("new", 73, Deadline);
        var payload = JournalEntryPayloadKit.Encode(entry);
        device.Arm(stage);
        var executor = WalTestJournal.Executor(journal);
        _ = await executor.ExecuteAsync(
            key,
            static (_, _) => ValueTask.FromResult(DurableMutationCondition<bool>.Apply()),
            new DurableMutationPipeline<(Stage Stage, CacheKey Key, CacheKey Victim, byte[] Payload, NodeCacheEntry<string> Entry, ICacheOwner<string> Memory, InterruptedWriter Device), bool>(
                (stage, key, victim, payload, entry, memory, device),
                static (state, reservation) =>
                {
                    if (state.Stage == Stage.BeforeHandoff)
                        Park(state.Stage);
                    reservation.PublishPutWithEviction(state.Key, state.Payload, state.Victim.Key);
                },
                static async (state, ct) =>
                {
                    _ = await Assert.That(state.Device.Synced).IsTrue();
                    if (state.Stage == Stage.BeforeApply)
                        Park(state.Stage);
                    _ = await state.Memory.RemoveRecoveryAsync(state.Victim, ct);
                    await state.Memory.InsertRecoveryAsync(state.Key, state.Entry, ct);
                    return state.Memory.GetEntry(state.Key, ct)?.Version == 73 && state.Memory.GetEntry(state.Victim, ct) == null;
                },
                static (state, applied) =>
                {
                    if (applied && state.Stage == Stage.BeforeReply)
                        Park(state.Stage);
                }),
            token);
    }

    private sealed class InterruptedWriter : IJournalSegmentWriter
    {
        private readonly IJournalSegmentWriter _inner = JournalSegmentWriterFactory.Create();
        private volatile Stage _stage;

        private bool _written;

        public long Length => _inner.Length;

        internal bool Synced { get; private set; }

        public void Dispose() => _inner.Dispose();

        public void FlushToDisk()
        {
            if (_stage == Stage.SessionBeforeSync)
                Park(_stage);
            _inner.FlushToDisk();
            if (_stage is Stage.SessionBeforeApply or Stage.CapacityBeforeApply)
                Park(_stage);
            if (_written)
                Synced = true;
        }

        public void OpenSegment(string path, bool append) => _inner.OpenSegment(path, append);

        public void Truncate(long length) => _inner.Truncate(length);

        public void Write(ReadOnlySpan<byte> buffer, long fileOffset)
        {
            var stage = _stage;
            if (stage == Stage.PartialBlock)
            {
                _inner.Write(buffer[..^1], fileOffset);
                Park(stage);
            }

            _inner.Write(buffer, fileOffset);
            _written = stage != default;
            if (stage == Stage.BeforeSync)
                Park(stage);
        }

        internal void Arm(Stage stage) => _stage = stage;
    }
}

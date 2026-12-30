using System;
using System.Threading;
using System.Threading.Tasks;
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
            if (_stage == Stage.SessionBeforeApply)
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

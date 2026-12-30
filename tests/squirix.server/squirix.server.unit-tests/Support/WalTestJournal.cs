using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Opens a single producer lane over the same verified WAL prefix as server startup.</summary>
internal static class WalTestJournal
{
    internal static async Task<WalCoordinator> OpenAsync(PersistenceOptions options, Ledger ledger, TimeProvider clock, CancellationToken token)
    {
        var manifest = await ledger.ReadCurrentOrDefaultAsync(token);
        var recovery = JournalCoordinatorFactory.PrepareHosted(options, manifest, [], token);
        return new WalCoordinator(options, ledger, (recovery, new AsyncManualResetEvent(true)), 1, NullLoggerFactory.Instance, clock);
    }

    internal static async Task<WalCoordinator> OpenDeviceAsync(
        PersistenceOptions options,
        Ledger ledger,
        IJournalSegmentWriter device,
        IServerLoggerFactory logs,
        TimeProvider clock,
        CancellationToken token)
    {
        // Start with a valid empty segment so the fault targets data I/O, not the initial header sync.
        WriteSegment(JournalPaths.BuildSegmentPath(options.DataDir, 1));
        var recovery = await PrepareAsync(options, ledger, token);
        return new WalCoordinator(options, ledger, (recovery, new AsyncManualResetEvent(true)), 1, logs, clock, device);
    }

    internal static DurableMutationExecutor Executor(WalCoordinator journal) =>
        new(journal, NullLogger<DurableMutationExecutor>.Instance) { Wal = new WalMutationRoute(journal.ReadyQueue, static _ => 0) };

    internal static DurableMutationExecutor Executor(WalCoordinator journal, IServerLogger<DurableMutationExecutor> logger) =>
        new(journal, logger) { Wal = new WalMutationRoute(journal.ReadyQueue, static _ => 0) };

    internal static async Task<WalRecovery> PrepareAsync(PersistenceOptions options, Ledger ledger, CancellationToken token) =>
        JournalCoordinatorFactory.PrepareHosted(options, await ledger.ReadCurrentOrDefaultAsync(token), [], token);

    internal static IEnumerable<JournalRecord> Replay(string directory, CancellationToken token)
    {
        var (_, last) = JournalReader.GetSegmentRange(directory);
        var state = new State { CurrentJournal = Math.Max(1, last) };
        return WalRecovery.Prepare(directory, state, [], token).Replay(token);
    }

    internal static void WriteSegment(string path, params ReadOnlySpan<JournalRecord> records)
    {
        using var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write);
        RandomAccess.Write(handle, WalBlockHeader.Segment, 0);
        long offset = WalBlockHeader.Segment.Length;
        foreach (var record in records)
        {
            var block = PreparedWalBlock.Prepare([record]);
            var bytes = new byte[block.TotalLength];
            block.CopyTo(bytes, record.Sequence);
            RandomAccess.Write(handle, bytes, offset);
            offset += bytes.Length;
        }
    }

    internal static async Task WriteUnknownOpcodeAsync(string directory, byte opcode, CancellationToken token, JournalRecord? following = null)
    {
        var path = JournalPaths.BuildSegmentPath(directory, 1);
        var first = BinaryJournalTestSegmentWriter.BuildPutRecord(1, "a", "v");
        if (following == null)
            WriteSegment(path, first);
        else
            WriteSegment(path, first, following);

        var bytes = await File.ReadAllBytesAsync(path, token);
        SetOpcode(bytes, opcode);
        await File.WriteAllBytesAsync(path, bytes, token);
    }

    private static void SetOpcode(byte[] bytes, byte opcode)
    {
        var block = bytes.AsSpan(WalBlockHeader.Segment.Length);
        var length = BinaryPrimitives.ReadInt32LittleEndian(block[16..]);
        var payload = block.Slice(WalBlockHeader.Size, length);
        payload[sizeof(ulong) + sizeof(long)] = opcode;
        WalBlockHeader.Write(block, 1, 1, length, Crc32C.Compute(payload));
        WalBlockHeader.WriteTrailer(block[(WalBlockHeader.Size + length)..], block[..WalBlockHeader.Size]);
    }
}

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Applies the metadata group's committed entries to a durable catalog instead of a cache.</summary>
/// <remarks>The existing replica applier lease serializes incoming applications and leader recovery.</remarks>
internal sealed class CatalogReplicaState
{
    private readonly CatalogGenesisFile _genesis;
    private readonly IFollowerLog _log;
    private readonly CatalogCheckpointStore _store;
    private CatalogCheckpoint? _current;

    internal CatalogReplicaState(CatalogCheckpointStore store, CatalogGenesisFile genesis, IFollowerLog log)
    {
        if (!string.Equals(log.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            throw new ArgumentException("Catalog state requires the metadata group log.", nameof(log));

        _store = store;
        _genesis = genesis;
        _log = log;
    }

    internal CatalogBootstrapProgress? BootstrapProgress { get; init; }

    internal CatalogCheckpoint? Current => Volatile.Read(ref _current);

    internal AppliedIndexSignal? PublishedRevision { get; init; }

    internal void AdoptImage(in GroupSnapshot snapshot) => Publish(DecodeImage(in snapshot));

    internal async ValueTask ApplyAsync(ulong index, ReadOnlyMemory<byte> expected, CancellationToken cancellationToken)
    {
        var status = await _log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (index > status.CommitIndex || (_log is FollowerLog local && index > local.Metadata.DurableCommitIndex))
            throw new InvalidOperationException("Catalog apply requires a durable commit.");

        var stored = await _log.ReadEntriesAsync(index, 1, cancellationToken).ConfigureAwait(false);
        if (stored.Entries.Count != 1 || stored.Entries[0].LogIndex != index || !stored.Entries[0].PayloadSpan.SequenceEqual(expected.Span))
            throw new InvalidDataException("Catalog apply does not match the committed bytes.");

        CatalogCheckpoint? applied;
        if (_store.RangeFormat && _log is FollowerLog raft && Current is { } current &&
            current.Revision == status.LastAppliedIndex && index == current.Revision + 1)
            applied = await ApplyNextAsync(raft, current, stored.Entries[0], cancellationToken).ConfigureAwait(false);
        else
            applied = await _store.ReplayThroughAsync(_log, _genesis, index, cancellationToken).ConfigureAwait(false);

        Publish(applied);
    }

    internal GroupSnapshot? AttachImage(in GroupSnapshot boundary) => Current is { } captured && captured.Revision == boundary.LastIncludedIndex
        ? boundary with { CatalogImage = CatalogCheckpointStore.Pack(captured) }
        : null;

    internal async Task RecoverAsync(CancellationToken cancellationToken)
    {
        var recovered = await _store.ReplayCommittedAsync(_log, _genesis, cancellationToken).ConfigureAwait(false);
        Publish(recovered);
    }

    internal bool ValidatesImage(in GroupSnapshot snapshot)
    {
        try
        {
            var installed = DecodeImage(in snapshot);
            var known = Current;
            if (known?.Revision == installed.Revision)
                return CatalogCheckpointStore.Pack(known).AsSpan().SequenceEqual(snapshot.CatalogImage.Span);

            known?.ValidateSuccessor(installed);
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    private async Task<CatalogCheckpoint> ApplyNextAsync(FollowerLog log, CatalogCheckpoint previous, FollowerLogEntry entry, CancellationToken token)
    {
        var next = CatalogLogApply.Apply(previous, _genesis, in entry, true);
        previous.ValidateSuccessor(next);
        if (CatalogLogReplay.CanDefer(next))
            CatalogCheckpointStore.ValidateDeferred(next);
        else
            await _store.WriteAsync(next, token).ConfigureAwait(false);

        return await log.AcceptDurableProjectionAsync(next.Revision, token).ConfigureAwait(false)
            ? next
            : throw new InvalidDataException("Catalog log refused to advance past its committed state.");
    }

    private CatalogCheckpoint DecodeImage(in GroupSnapshot snapshot) => CatalogCheckpointStore.DecodeSnapshot(_genesis.Manifest, in snapshot, _store.RangeFormat);

    private void Publish(CatalogCheckpoint? checkpoint)
    {
        var previous = Current;
        Volatile.Write(ref _current, checkpoint);
        if (checkpoint != null)
        {
            PublishedRevision?.Notify(checkpoint.Revision);
            BootstrapProgress?.OnCatalogPublished(previous, checkpoint);
        }
    }
}

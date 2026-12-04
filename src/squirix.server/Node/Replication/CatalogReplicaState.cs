using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Applies the metadata group's committed entries to a durable catalog instead of a cache.</summary>
/// <remarks>The existing replica applier lease serializes incoming applications and leader recovery.</remarks>
internal sealed class CatalogReplicaState
{
    private readonly CatalogCheckpointStore _store;
    private readonly CatalogGenesisFile _genesis;
    private readonly IFollowerLog _log;
    private CatalogCheckpoint? _current;

    internal CatalogReplicaState(CatalogCheckpointStore store, CatalogGenesisFile genesis, IFollowerLog log)
    {
        if (!string.Equals(log.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            throw new ArgumentException("Catalog state requires the metadata group log.", nameof(log));

        _store = store;
        _genesis = genesis;
        _log = log;
    }

    internal CatalogCheckpoint? Current => Volatile.Read(ref _current);

    internal GroupSnapshot? AttachImage(in GroupSnapshot boundary) =>
        Current is { } captured && captured.Revision == boundary.LastIncludedIndex
            ? boundary with { CatalogImage = CatalogCheckpointStore.Pack(captured) }
            : null;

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

    internal void AdoptImage(in GroupSnapshot snapshot) => Volatile.Write(ref _current, DecodeImage(in snapshot));

    internal async Task RecoverAsync(CancellationToken cancellationToken)
    {
        var recovered = await _store.ReplayCommittedAsync(_log, _genesis, cancellationToken).ConfigureAwait(false);
        Volatile.Write(ref _current, recovered);
    }

    internal async ValueTask ApplyAsync(ulong index, ReadOnlyMemory<byte> expected, CancellationToken cancellationToken)
    {
        var status = await _log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (index > status.CommitIndex)
            throw new InvalidOperationException("Catalog apply requires a durable commit.");

        var stored = await _log.ReadEntriesAsync(index, 1, cancellationToken).ConfigureAwait(false);
        if (stored.Entries.Count != 1 || stored.Entries[0].LogIndex != index || !stored.Entries[0].PayloadSpan.SequenceEqual(expected.Span))
            throw new InvalidDataException("Catalog apply does not match the committed bytes.");

        var applied = await _store.ReplayThroughAsync(_log, _genesis, index, cancellationToken).ConfigureAwait(false);
        Volatile.Write(ref _current, applied);
    }

    private CatalogCheckpoint DecodeImage(in GroupSnapshot snapshot)
    {
        var installed = CatalogCheckpointStore.Decode(snapshot.CatalogImage.Span);
        if (installed.Revision != snapshot.LastIncludedIndex || installed.Membership == null)
            throw new InvalidDataException("The catalog image does not match the Raft snapshot boundary.");

        _genesis.Manifest.ValidateMembers(installed.Membership);
        return installed;
    }
}

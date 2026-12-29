using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;

namespace Squirix.Server.Node.Services;

/// <summary>A serialized adapter access whose response bytes belong only to its active caller.</summary>
/// <remarks>
/// The leader captures the payload from the same entry and clock as the renewal decision. The completion
/// signal publishes it only after commit and apply. Durable outcomes contain no reference to these bytes.
/// A replay can prove a renewal but cannot reconstruct the original Get payload from its compact receipt.
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaDistributedAccessRequest : ReplicaCommitRequestBase
{
    private readonly bool _refresh;

    internal ReplicaDistributedAccessRequest(string operationId, string cacheName, string key, bool refresh)
        : base(cacheName, operationId, key)
    {
        _refresh = refresh;
        ReplayBeforePrepare = true;
    }

    /// <summary>Gets the immutable bytes captured at prepare, read by the caller after completion.</summary>
    internal ReadOnlyMemory<byte>? Payload { get; private set; }

    /// <inheritdoc />
    internal override async ValueTask<PreparedReplicaMutation> PrepareAsync(ReplicaMutationFactory factory, ulong index, CancellationToken cancellationToken)
    {
        var prepared = await factory.PrepareDistributedAccessAsync(OperationId, Scope, Key, _refresh, index, cancellationToken).ConfigureAwait(false);
        Payload = prepared.Payload;
        return prepared.Mutation;
    }

    /// <summary>Releases the response reference once the caller has copied it or the commit failed.</summary>
    internal void ReleasePayload() => Payload = null;

    internal override void Replay(ReadOnlyMemory<byte> outcome)
    {
        if (_refresh)
            Succeed(outcome);
        else
            Fail(ServerOpContract.CommitOutcomeUnknown());
    }

    /// <inheritdoc />
    protected override byte[] Fingerprint() => ReplicaOperationFingerprints.DistributedAccess(OperationId, Scope, Key, _refresh);
}

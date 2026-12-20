using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>A <see cref="ReplicaCommitRequestBase" /> that carries the arguments of its write.</summary>
/// <typeparam name="TState">The arguments of the write.</typeparam>
[Immutable]
internal sealed class ReplicaStateCommitRequest<TState> : ReplicaCommitRequestBase
{
    private readonly Func<TState, byte[]> _fingerprint;
    private readonly Func<ReplicaMutationFactory, TState, ulong, CancellationToken, ValueTask<PreparedReplicaMutation>> _prepare;
    private readonly TState _arguments;

    /// <summary>Initializes a new instance of the <see cref="ReplicaStateCommitRequest{TState}" /> class.</summary>
    /// <param name="write">The cache scope, the client operation identifier, and the cache key of the write.</param>
    /// <param name="state">The arguments of the write.</param>
    /// <param name="fingerprint">Computes the operation fingerprint of the write from its arguments.</param>
    /// <param name="prepare">Prepares the mutation from the running factory, the arguments, and the log index it is appended at.</param>
    internal ReplicaStateCommitRequest(
        (string Scope, string OperationId, string Key) write,
        TState state,
        Func<TState, byte[]> fingerprint,
        Func<ReplicaMutationFactory, TState, ulong, CancellationToken, ValueTask<PreparedReplicaMutation>> prepare)
        : base(write.Scope, write.OperationId, write.Key)
    {
        ArgumentNullException.ThrowIfNull(fingerprint);
        ArgumentNullException.ThrowIfNull(prepare);
        _arguments = state;
        _fingerprint = fingerprint;
        _prepare = prepare;
    }

    /// <inheritdoc />
    internal override bool HasRangeAuthority(ReplicaGroupCommitter committer)
    {
        if (_arguments is not ReplicaAtomicRemove.Request removal)
            return base.HasRangeAuthority(committer);

        foreach (var key in removal.Keys)
        {
            if (!committer.HasRangeAuthority(Scope, key))
                return false;
        }

        return true;
    }

    protected override byte[] Fingerprint() => _fingerprint(_arguments);

    /// <inheritdoc />
    internal override ValueTask<PreparedReplicaMutation> PrepareAsync(ReplicaMutationFactory factory, ulong index, CancellationToken cancellationToken) =>
        _prepare(factory, _arguments, index, cancellationToken);
}

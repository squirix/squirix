using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;

namespace Squirix.Server.TestKit.Replication;

/// <summary>The leader table of a node whose groups no election leads: the ring owner of every group leads it, always in term one.</summary>
/// <remarks>
/// It reproduces static ownership exactly: this node has authority over its own group only, every other group routes to its owner, no
/// route is ever refuted or learned, and a leader is always known, so nothing waits.
/// </remarks>
[Immutable]
internal sealed class StaticLeaderTable : IDirectLeaderTable
{
    /// <summary>The term every static leader leads.</summary>
    internal const ulong StaticTerm = 1;

    private readonly string _selfId;

    /// <summary>Initializes a new instance of the <see cref="StaticLeaderTable" /> class.</summary>
    /// <param name="selfId">The identifier of this node, the leader of its own group.</param>
    /// <param name="soleNode">Whether this node is the only configured member of the ring.</param>
    internal StaticLeaderTable(string selfId, bool soleNode = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(selfId);
        _selfId = selfId;
        SoleOwner = soleNode ? selfId : null;
    }

    /// <summary>Gets the owner shared by every key in a single-node ring.</summary>
    public string? SoleOwner { get; }

    /// <inheritdoc />
    public bool HasLocalAuthority(string groupId, out ulong term)
    {
        var own = IsOwn(groupId);
        term = own ? StaticTerm : 0;
        return own;
    }

    /// <inheritdoc />
    /// <remarks>The ring owner always leads statically, so nothing is learned.</remarks>
    void IGroupLeaderTable.Learn(string groupId, in LeaderRoute hint)
    {
    }

    /// <inheritdoc />
    public GroupLeaderView Read(string groupId) => new(true, IsOwn(groupId), false, StaticTerm, StaticTerm, new LeaderRoute(groupId, StaticTerm));

    /// <inheritdoc />
    void IGroupLeaderTable.Refute(string groupId, in LeaderRoute route)
    {
    }

    /// <inheritdoc />
    public bool TryGetLeader(string groupId, out LeaderRoute route)
    {
        route = new LeaderRoute(groupId, StaticTerm);
        return true;
    }

    /// <inheritdoc />
    public bool TryGetLearnedLeader(string groupId, out LeaderRoute route)
    {
        route = default;
        return false;
    }

    /// <inheritdoc />
    /// <remarks>A statically led group never waits: its ring owner has authority from the start, and no other node ever gets it.</remarks>
    public ValueTask<bool> WaitForAuthorityAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken) => ValueTask.FromResult(HasLocalAuthority(groupId, out _));

    /// <inheritdoc />
    public ValueTask<bool> WaitForLeaderAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken) => ValueTask.FromResult(true);

    /// <inheritdoc />
    public ValueTask<LeaderRoute> WaitForLeaderChangeAsync(string groupId, LeaderRoute previous, TimeSpan timeout, CancellationToken cancellationToken) =>
        ValueTask.FromResult(default(LeaderRoute));

    private bool IsOwn(string groupId) => string.Equals(groupId, _selfId, StringComparison.Ordinal);
}

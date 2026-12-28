using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime;

/// <summary>Only the local group can be served without a catalog.</summary>
[Immutable]
internal sealed class StandaloneLeaderTable : IDirectLeaderTable
{
    internal const ulong LocalTerm = 1;

    internal StandaloneLeaderTable(string selfId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(selfId);
        SoleOwner = selfId;
    }

    public string SoleOwner { get; }

    /// <inheritdoc />
    public bool HasLocalAuthority(string groupId, out ulong term)
    {
        var own = IsOwn(groupId);
        term = own ? LocalTerm : 0;
        return own;
    }

    /// <inheritdoc />
    void IGroupLeaderTable.Learn(string groupId, in LeaderRoute hint)
    {
    }

    /// <inheritdoc />
    public GroupLeaderView Read(string groupId) => IsOwn(groupId) ? new GroupLeaderView(true, true, false, LocalTerm, LocalTerm, new LeaderRoute(groupId, LocalTerm)) : default;

    /// <inheritdoc />
    void IGroupLeaderTable.Refute(string groupId, in LeaderRoute route)
    {
    }

    /// <inheritdoc />
    public bool TryGetLeader(string groupId, out LeaderRoute route)
    {
        route = IsOwn(groupId) ? new LeaderRoute(groupId, LocalTerm) : default;
        return IsOwn(groupId);
    }

    /// <inheritdoc />
    public bool TryGetLearnedLeader(string groupId, out LeaderRoute route)
    {
        route = default;
        return false;
    }

    /// <inheritdoc />
    public ValueTask<bool> WaitForAuthorityAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken) => ValueTask.FromResult(HasLocalAuthority(groupId, out _));

    /// <inheritdoc />
    public ValueTask<bool> WaitForLeaderAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken) => ValueTask.FromResult(IsOwn(groupId));

    /// <inheritdoc />
    public ValueTask<LeaderRoute> WaitForLeaderChangeAsync(string groupId, LeaderRoute previous, TimeSpan timeout, CancellationToken cancellationToken) =>
        ValueTask.FromResult(default(LeaderRoute));

    private bool IsOwn(string groupId) => string.Equals(groupId, SoleOwner, StringComparison.Ordinal);
}

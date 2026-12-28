using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>One page of the metadata group followed by active data groups in catalog order.</summary>
public sealed class ReplicaGroupsResult : PageResult
{
    internal ReplicaGroupsResult(ClusterReadView view, bool confirmed)
        : base(view, confirmed)
    {
        Groups = view.Groups;
    }

    /// <summary>Gets a value indicating whether the requested page is available.</summary>
    [MemberNotNullWhen(true, nameof(Groups))]
    public bool IsSuccess => Groups != null;

    /// <summary>Gets the metadata group followed by active data groups in catalog order, or null on refusal.</summary>
    public IReadOnlyList<ReplicaGroup>? Groups { get; }
}

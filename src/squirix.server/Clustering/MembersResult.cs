using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>One page of active members in admission order.</summary>
public sealed class MembersResult : PageResult
{
    internal MembersResult(ClusterReadView view, bool confirmed)
        : base(view, confirmed)
    {
        Members = view.Members;
    }

    /// <summary>Gets a value indicating whether the requested page is available.</summary>
    [MemberNotNullWhen(true, nameof(Members))]
    public bool IsSuccess => Members != null;

    /// <summary>Gets active members in admission order, or null on refusal.</summary>
    public IReadOnlyList<Member>? Members { get; }
}

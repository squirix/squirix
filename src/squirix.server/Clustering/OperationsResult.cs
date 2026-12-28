using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>One page of active and retained operations in catalog traversal order.</summary>
public sealed class OperationsResult : PageResult
{
    internal OperationsResult(ClusterReadView view, bool confirmed)
        : base(view, confirmed)
    {
        Operations = view.Operations;
    }

    /// <summary>Gets a value indicating whether the requested page is available.</summary>
    [MemberNotNullWhen(true, nameof(Operations))]
    public bool IsSuccess => Operations != null;

    /// <summary>Gets active and retained operations in catalog traversal order, or null on refusal.</summary>
    public IReadOnlyList<Operation>? Operations { get; }
}

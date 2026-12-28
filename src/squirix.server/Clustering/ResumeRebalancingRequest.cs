using System;

namespace Squirix.Server.Clustering;

/// <summary>Resumes new placement work without changing any other policy settings.</summary>
public sealed class ResumeRebalancingRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the catalog revision on which the edit is based.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the policy revision on which the edit is based.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }
}

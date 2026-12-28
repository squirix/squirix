using System;

namespace Squirix.Server.Clustering;

/// <summary>Authorizes one explicitly requested replacement in the dynamic metadata quorum.</summary>
public sealed class MetadataReplacementOptions
{
    /// <summary>Gets or sets the admitted node that will catch up before joining the metadata voter set.</summary>
    public string CandidateNodeId { get; set; } = string.Empty;

    /// <summary>Gets or sets the durable operation ID. Keep it stable across an operator retry or restart.</summary>
    public Guid OperationId { get; set; }

    /// <summary>Gets or sets the current metadata voter to replace after joint consensus.</summary>
    public string ReplacedNodeId { get; set; } = string.Empty;

    internal bool IsValid() => OperationId != Guid.Empty && !string.IsNullOrWhiteSpace(CandidateNodeId) && !string.IsNullOrWhiteSpace(ReplacedNodeId) &&
                               !string.Equals(CandidateNodeId, ReplacedNodeId, StringComparison.Ordinal);

    internal MetadataReplacementOptions Snapshot() => new()
    {
        OperationId = OperationId,
        CandidateNodeId = CandidateNodeId,
        ReplacedNodeId = ReplacedNodeId,
    };
}

using System.Threading.Tasks;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Optional tags for a <see cref="Abstractions.JournalOperationKind" /> trace scope.</summary>
[Immutable]
internal sealed record JournalOperationTraceContext
{
    internal int? BlockBytes { get; init; }

    internal bool? GroupCommitEnabled { get; init; }

    internal string? Namespace { get; init; }

    internal int? PayloadBytes { get; init; }

    internal Task? ReplicaSync { get; init; }
}

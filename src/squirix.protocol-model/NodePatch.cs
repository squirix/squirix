using System.Collections.Generic;
using Squirix.Attributes;

namespace Squirix.ProtocolModel;

/// <summary>Optional overrides applied by protocol-model transition patch helpers.</summary>
[Immutable]
internal readonly record struct NodePatch
{
    internal int? AppliedIndex { get; init; }

    internal int? CommitIndex { get; init; }

    internal int? CurrentTerm { get; init; }

    internal int? DurableCommitIndex { get; init; }

    internal int? KnownLeaderId { get; init; }

    internal int? KnownLeaderTerm { get; init; }

    internal IReadOnlyList<LogEntry>? LogEntries { get; init; }

    internal int? ReadAcks { get; init; }

    internal int? ReadIndex { get; init; }

    internal bool? ReadReady { get; init; }

    internal NodeRole? Role { get; init; }

    internal bool? Stopping { get; init; }

    internal bool? Unseeded { get; init; }

    internal int? VotedFor { get; init; }

    internal int? VotesGranted { get; init; }
}

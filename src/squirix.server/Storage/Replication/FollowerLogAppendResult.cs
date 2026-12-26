using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>Outcome of a replica log append attempt.</summary>
/// <param name="Success">Determines whether the appending was accepted.</param>
/// <param name="RefusalCode">Stable refusal marker when the appending was not accepted; otherwise empty.</param>
/// <param name="CurrentTerm">The durable term after processing the request.</param>
/// <param name="LastLogIndex">The durable last log index after processing the request.</param>
[Immutable]
internal readonly record struct FollowerLogAppendResult(bool Success, string RefusalCode, ulong CurrentTerm, ulong LastLogIndex)
{
    /// <summary>Gets or initializes a value indicating whether the follower must defer its own campaign.</summary>
    internal bool CampaignDeferred { get; init; }

    /// <summary>Gets a value indicating whether the replying node reported critical memory pressure; an older node reports <see langword="false" />.</summary>
    internal bool MemoryPressure { get; init; }

    /// <summary>Gets the successful responder's observed UTC ticks, or zero when no usable sample was received.</summary>
    internal long ObservedUtcTicks { get; init; }

    /// <summary>Gets the local monotonic timestamp taken before sending the sampled request, or zero without a sample.</summary>
    internal long SentTimestamp { get; init; }

    /// <summary>
    /// A ready log must have persisted the requested term. An incomplete copy
    /// can still report an older durable term while awaiting repair.
    /// </summary>
    /// <param name="requestTerm">The term in the incoming request.</param>
    /// <returns>Whether the log contains a term different from the request term.</returns>
    internal bool HasForeignLogTerm(ulong requestTerm) =>
        CurrentTerm != requestTerm && (Success || string.Equals(RefusalCode, FollowerLogRefusal.LogMismatch, StringComparison.Ordinal));

    /// <summary>Tells whether the reply shows that the sender is the current leader of the copy.</summary>
    /// <param name="requestTerm">The term of the append request.</param>
    /// <returns>
    /// <see langword="true" /> for an accepted append, a log mismatch, and an incomplete copy that refuses a request whose term is not stale: the
    /// leader only lacks entries or waits for a state transfer.
    /// </returns>
    internal bool ShowsLeader(ulong requestTerm) =>
        (CurrentTerm == requestTerm && (Success || string.Equals(RefusalCode, FollowerLogRefusal.LogMismatch, StringComparison.Ordinal))) ||
        (string.Equals(RefusalCode, FollowerLogRefusal.Incomplete, StringComparison.Ordinal) && CurrentTerm <= requestTerm);
}

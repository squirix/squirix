using System.Collections.Generic;

namespace Squirix.ProtocolModel;

internal static class ModelTransitionUtil
{
    internal static List<LogEntry> AppendEntry(IReadOnlyList<LogEntry> log, LogEntry entry)
    {
        var result = new List<LogEntry>(log.Count + 1);
        for (var i = 0; i < log.Count; i++)
        {
            if (log[i].Index == entry.Index)
                continue;

            if (log[i].Index > entry.Index)
                break;

            result.Add(log[i]);
        }

        result.Add(entry);
        return result;
    }

    internal static int[] CloneInts(IReadOnlyList<int> values)
    {
        var copy = new int[values.Count];
        for (var i = 0; i < values.Count; i++)
            copy[i] = values[i];

        return copy;
    }

    internal static List<InFlightMessage> CloneMessages(IReadOnlyList<InFlightMessage> messages, int additionalCapacity)
    {
        var copy = new List<InFlightMessage>(messages.Count + additionalCapacity);
        for (var i = 0; i < messages.Count; i++)
            copy.Add(messages[i]);

        return copy;
    }

    internal static NodeState[] CloneNodes(IReadOnlyList<NodeState> nodes)
    {
        var copy = new NodeState[nodes.Count];
        for (var i = 0; i < nodes.Count; i++)
            copy[i] = nodes[i];

        return copy;
    }

    /// <summary>Sends a leader's new last entry to every member it can reach.</summary>
    /// <param name="state">The state before the entry was appended.</param>
    /// <param name="from">The leader.</param>
    /// <param name="entry">The entry, of the leader's term.</param>
    /// <param name="prevLogTerm">The term of the entry before it in the leader's log, or 0 for the first entry.</param>
    /// <param name="messages">The messages in flight.</param>
    /// <param name="nextId">The next message id.</param>
    /// <returns>The next message id after the sends.</returns>
    internal static int EnqueueAppendEntries(ClusterState state, int from, LogEntry entry, int prevLogTerm, List<InFlightMessage> messages, int nextId)
    {
        for (var j = 0; j < state.Nodes.Count; j++)
        {
            if (j == from || !state.CanCommunicate(from, j))
                continue;

            messages.Add(new InFlightMessage(nextId++, MessagePayload.Append((from, j, entry.Term), entry, prevLogTerm)));
        }

        return nextId;
    }

    internal static int EnqueueReadIndexRequests(ClusterState state, int from, int term, int readIndex, List<InFlightMessage> messages, int nextId)
    {
        for (var j = 0; j < state.Nodes.Count; j++)
        {
            if (j == from || !state.CanCommunicate(from, j))
                continue;

            messages.Add(new InFlightMessage(nextId++, MessagePayload.ReadRequest(from, j, term, readIndex)));
        }

        return nextId;
    }

    internal static int EnqueueVoteRequests(ClusterState state, int from, int term, NodeState candidate, List<InFlightMessage> messages, int nextId)
    {
        for (var j = 0; j < state.Nodes.Count; j++)
        {
            if (j == from || !state.CanCommunicate(from, j))
                continue;

            messages.Add(new InFlightMessage(nextId++, MessagePayload.VoteRequest(from, j, term, candidate.LastLogIndex, candidate.LastLogTerm)));
        }

        return nextId;
    }

    internal static LogEntry? FindEntry(IReadOnlyList<LogEntry> log, int index)
    {
        for (var i = 0; i < log.Count; i++)
        {
            if (log[i].Index == index)
                return log[i];
        }

        return null;
    }

    internal static NodeState Patch(NodeState node, in NodePatch patch)
    {
        var runtime = PatchRuntime(node, in patch);
        return node.With(
            patch.Role ?? node.Role,
            patch.CurrentTerm ?? node.CurrentTerm,
            patch.VotedFor ?? node.VotedFor,
            patch.LogEntries ?? node.LogEntries,
            in runtime,
            patch.Unseeded ?? node.Unseeded);
    }

    internal static List<LogEntry> TruncateTo(IReadOnlyList<LogEntry> log, int lastIndex, int additionalCapacity = 0)
    {
        var result = new List<LogEntry>(log.Count + additionalCapacity);
        for (var i = 0; i < log.Count; i++)
        {
            if (log[i].Index <= lastIndex)
                result.Add(log[i]);
        }

        return result;
    }

    private static NodeRuntime PatchRuntime(NodeState node, in NodePatch patch)
    {
        var patchCommitIndex = patch.CommitIndex ?? node.CommitIndex;
        var patchAppliedIndex = patch.AppliedIndex ?? node.AppliedIndex;
        var patchVotesGranted = patch.VotesGranted ?? node.VotesGranted;
        var patchReadIndex = patch.ReadIndex ?? node.ReadIndex;
        var patchReadAcks = patch.ReadAcks ?? node.ReadAcks;
        var patchReadReady = patch.ReadReady ?? node.ReadReady;
        var patchStopping = patch.Stopping ?? node.Stopping;
        return NodeRuntime.Create(patchCommitIndex, patchAppliedIndex, patchVotesGranted, patchReadIndex, patchReadAcks, patchReadReady, patchStopping) with
        {
            KnownLeaderTerm = patch.KnownLeaderTerm ?? node.KnownLeaderTerm,
            KnownLeaderId = patch.KnownLeaderId ?? node.KnownLeaderId,
            DurableCommitIndex = ResolveDurableCommitIndex(node, in patch),
        };
    }

    private static int ResolveDurableCommitIndex(NodeState node, in NodePatch patch) =>
        patch.DurableCommitIndex ?? patch.CommitIndex ?? (WritesElectionMetadata(node, in patch) ? node.CommitIndex : node.DurableCommitIndex);

    private static bool WritesElectionMetadata(NodeState node, in NodePatch patch) =>
        (patch.CurrentTerm is { } term && term != node.CurrentTerm) || (patch.VotedFor is { } vote && vote != node.VotedFor);
}

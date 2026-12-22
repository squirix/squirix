using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>
/// Checks one cluster's register history at ordered application and lookup. Configuration and serving
/// events come from independently verified membership, barrier and geometry transitions.
/// </summary>
internal sealed class RangeResponseTrace
{
    private readonly Dictionary<Guid, Leadership> _leaders = [];
    private readonly Dictionary<Guid, ulong> _terms = [];
    private readonly Dictionary<(string Cache, string Key), Authority> _owners = [];
    private readonly Dictionary<(string Cache, string Key), string?> _values = [];
    private readonly Dictionary<(string Cache, string Operation), RangeResponseRound> _receipts = [];
    private readonly Dictionary<Guid, (ulong Index, int Ordinal)> _applied = [];
    private readonly Dictionary<(string Cache, string Operation), (string Key, ulong Start)> _reads = [];
    private readonly HashSet<(string Cache, string Operation)> _completedReads = [];

    // Supply only committed, applied configurations after the current-term barrier.
    internal bool Establish(Guid group, ulong term, ulong configuration, RangeResponseVoter leader,
        RangeResponseVoter[] voters, RangeResponseVoter[]? incoming = null)
    {
        if (group == Guid.Empty || term == 0 || configuration == 0 || term < _terms.GetValueOrDefault(group) ||
            !Valid(voters) || (incoming != null && !Valid(incoming)) ||
            (!Array.Exists(voters, x => x == leader) && (incoming == null || !Array.Exists(incoming, x => x == leader))))
            return false;

        var current = new HashSet<RangeResponseVoter>(voters);
        var next = new HashSet<RangeResponseVoter>(incoming ?? voters);
        if (_leaders.TryGetValue(group, out var previous))
        {
            if (configuration < previous.Configuration || (term == previous.Term && previous.Leader != leader))
                return false;

            if (configuration == previous.Configuration && (!previous.Current.SetEquals(current) || !previous.Next.SetEquals(next)))
                return false;
        }

        _leaders[group] = new Leadership(term, configuration, leader, current, next);
        _terms[group] = term;
        return true;
    }

    internal bool Serve(string cache, string key, Guid group, ulong epoch)
    {
        if (group == Guid.Empty || epoch == 0 || string.IsNullOrEmpty(key) || !_leaders.ContainsKey(group) ||
            (_owners.TryGetValue((cache, key), out var prior) && (!prior.Fenced || epoch <= prior.Epoch)))
            return false;

        _owners[(cache, key)] = new Authority(group, epoch, false);
        return true;
    }

    internal bool Fence(string cache, string key, Guid group, ulong epoch)
    {
        if (!_owners.TryGetValue((cache, key), out var owner) || owner != new Authority(group, epoch, false))
            return false;

        _owners[(cache, key)] = owner with { Fenced = true };
        return true;
    }

    // The geometry checker must first match the terminal abort to the original attempt.
    internal bool ResumeAfterAbort(string cache, string key, Guid group, ulong epoch)
    {
        if (!_owners.TryGetValue((cache, key), out var owner) || owner != new Authority(group, epoch, true))
            return false;

        _owners[(cache, key)] = owner with { Fenced = false };
        return true;
    }

    // A logical operation identity includes client incarnation. A null value models an ordered delete.
    internal bool Apply(RangeResponseRound item, RangeResponseVoter leader, RangeResponseReply[] votes)
    {
        var identity = (item.Cache, item.Operation);
        if (!Authorized(item, leader, votes) || _receipts.ContainsKey(identity) ||
            _reads.ContainsKey(identity) || _completedReads.Contains(identity))
            return false;

        if (_applied.TryGetValue(item.Group, out var last) &&
            (item.Index < last.Index || (item.Index == last.Index && item.Ordinal <= last.Ordinal)))
            return false;

        _applied[item.Group] = (item.Index, item.Ordinal);
        _receipts.Add((item.Cache, item.Operation), item);
        _values[(item.Cache, item.Key)] = item.Value;
        return true;
    }

    // A delayed reply may replay a proved receipt. It cannot grant a new mutation or read.
    internal bool Acknowledge(RangeResponseRound item) =>
        _receipts.TryGetValue((item.Cache, item.Operation), out var receipt) && receipt == item;

    internal bool InvokeRead(string cache, string key, string operation, ulong invocation) =>
        invocation > 0 && !string.IsNullOrEmpty(key) && !string.IsNullOrEmpty(operation) &&
        !_completedReads.Contains((cache, operation)) && !_receipts.ContainsKey((cache, operation)) &&
        _reads.TryAdd((cache, operation), (key, invocation));

    // Sequence and invocation use the same monotonic trace counter across groups and terms.
    internal bool Read(RangeResponseRound round, RangeResponseVoter leader, RangeResponseReply[] votes,
        ulong appliedIndex, string? observed)
    {
        var request = (round.Cache, round.Operation);
        if (!_reads.TryGetValue(request, out var read) || read.Key != round.Key || read.Start >= round.Sequence ||
            !Authorized(round, leader, votes) || round.Value != null || appliedIndex < round.Index ||
            (_applied.TryGetValue(round.Group, out var last) && appliedIndex < last.Index) ||
            _values.GetValueOrDefault((round.Cache, round.Key)) != observed)
            return false;

        _reads.Remove(request);
        _completedReads.Add(request);
        return true;
    }

    private static bool Valid(RangeResponseVoter[] voters)
    {
        if (voters.Length is not (3 or 4 or 5))
            return false;

        var nodes = new HashSet<Guid>();
        foreach (var voter in voters)
            if (voter.Node == Guid.Empty || voter.Incarnation == 0 || !nodes.Add(voter.Node))
                return false;

        return true;
    }

    private bool Authorized(RangeResponseRound round, RangeResponseVoter leader, RangeResponseReply[] votes)
    {
        if (!_leaders.TryGetValue(round.Group, out var state))
            return false;

        var counted = new HashSet<RangeResponseVoter>();
        foreach (var vote in votes)
        {
            if (vote.Request.Group != round.Group)
                continue;

            if (vote.ResponseTerm > _terms[round.Group])
                _terms[round.Group] = vote.ResponseTerm;

            if (vote.Request == round && vote.ResponseTerm == round.Term && vote.Success)
                counted.Add(vote.Voter);
        }

        return round.Term == _terms[round.Group] && state.Term == round.Term && state.Leader == leader &&
            state.Configuration == round.Configuration && round.Index > 0 && round.Ordinal >= 0 &&
            !string.IsNullOrEmpty(round.Operation) && !string.IsNullOrEmpty(round.Key) &&
            _owners.GetValueOrDefault((round.Cache, round.Key)) == new Authority(round.Group, round.Epoch, false) &&
            round.Sequence > 0 && Majority(state.Current, counted) && Majority(state.Next, counted);
    }

    private static bool Majority(HashSet<RangeResponseVoter> voters, HashSet<RangeResponseVoter> counted)
    {
        var count = 0;
        foreach (var voter in voters)
            if (counted.Contains(voter))
                count++;

        return count > voters.Count / 2;
    }

    private sealed record Leadership(ulong Term, ulong Configuration, RangeResponseVoter Leader,
        HashSet<RangeResponseVoter> Current, HashSet<RangeResponseVoter> Next);

    private sealed record Authority(Guid Group, ulong Epoch, bool Fenced);
}

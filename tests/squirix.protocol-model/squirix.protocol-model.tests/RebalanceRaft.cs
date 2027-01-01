using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Bounded Raft abstraction with explicit persistence, commitment, application and elections.</summary>
/// <remarks>
/// Each voter records its accepted prefix. Elections require a committed prefix and a quorum in every active configuration.
/// This model schedules semantic events. The separate Raft protocol model exercises the underlying message rules.
/// </remarks>
internal sealed class RebalanceRaft
{
    private readonly List<Entry>[] _logs;
    private readonly int _original;
    private int _appliedItems;
    private int _next;
    private int _voters;

    internal RebalanceRaft(int replicas)
    {
        _logs = new List<Entry>[replicas + 1];
        for (var i = 0; i < _logs.Length; i++)
            _logs[i] = [];

        _original = (1 << replicas) - 1;
        _voters = _original;
        Online = _voters;
    }

    internal int Applied { get; private set; }

    internal bool CanServe => HasQuorum && Applied == Committed;

    internal int Committed { get; private set; }

    internal int Configuration { get; private set; } = 1;

    internal int ContactedVoters => Online & (_voters | _next);

    internal bool HasQuorum => (Online & (1 << Leader)) != 0 && HasMajority(Online, _voters) && (_next == 0 || HasMajority(Online, _next));

    internal int Leader { get; private set; }

    internal int Online { get; set; }

    internal int Replacement => _logs.Length - 1;

    internal int Snapshot { get; private set; }

    internal int Term { get; private set; } = 1;

    internal bool Append(Func<bool> first, params Func<bool>[] rest)
    {
        if (!CanServe)
            return false;

        var entry = Propose(first, rest);
        if (!Commit(entry))
            return false;

        ApplyAll();
        return entry.Results[0];
    }

    internal void ApplyAll()
    {
        while (Applied < Committed)
            _ = ApplyOne();
    }

    internal bool ApplyOne(bool publishPartial = false)
    {
        if (Applied == Committed)
            return false;

        var entry = _logs[Leader][Applied];
        entry.Results[_appliedItems] = entry.Apply(_appliedItems);
        _appliedItems++;
        if (_appliedItems != entry.Results.Length && !publishPartial)
            return true;
        _appliedItems = 0;
        Applied++;
        return true;
    }

    internal void BeginJoint()
    {
        _next = (_original & ~1) | (1 << Replacement);
        Online |= 1 << Replacement;
        Configuration++;
    }

    internal bool CaptureSnapshot(int index)
    {
        if (index > Applied)
            return false;

        Snapshot = Math.Max(Snapshot, index);
        return true;
    }

    internal bool CatchUpLearner()
    {
        if (!CanServe)
            return false;

        Install(Replacement, _logs[Leader], Committed);
        return true;
    }

    internal bool Commit(Entry entry)
    {
        var log = _logs[Leader];
        if (!HasQuorum || entry.Term != Term || entry.Index > log.Count || !ReferenceEquals(log[entry.Index - 1], entry))
            return false;

        for (var node = 0; node < _logs.Length; node++)
        {
            if (node != Leader && (Online & (1 << node)) != 0)
                Install(node, log, entry.Index);
        }

        Committed = Math.Max(Committed, entry.Index);
        return true;
    }

    internal bool Elect(int candidate, bool allowLagging = false)
    {
        var log = _logs[candidate];
        if ((Online & (1 << candidate)) == 0 || ((_voters | _next) & (1 << candidate)) == 0 || !HasMajority(Online, _voters) || (_next != 0 && !HasMajority(Online, _next)) ||
            (!allowLagging && log.Count < Committed))
            return false;

        if (log.Count < Committed)
            Install(candidate, _logs[Leader], Committed);

        Leader = candidate;
        Term++;
        if (log.Count > Committed)
            log.RemoveRange(Committed, log.Count - Committed);

        return true;
    }

    internal void Failover(bool apply = true)
    {
        var previous = Leader;
        var reachability = Online;
        Online &= ~(1 << previous);
        for (var node = 0; node < _logs.Length; node++)
        {
            if (!Elect(node))
                continue;

            if (apply)
                ApplyAll();

            Online = reachability;
            return;
        }

        throw new InvalidOperationException("The schedule did not leave an eligible majority.");
    }

    internal bool FinalizeJoint()
    {
        if (_next == 0 || !HasQuorum || _logs[Replacement].Count < Committed)
            return false;

        _voters = _next;
        _next = 0;
        Configuration++;
        return true;
    }

    internal Entry Propose(Func<bool> first, params Func<bool>[] rest)
    {
        var log = _logs[Leader];
        var entry = new Entry(Term, log.Count + 1, first, rest);
        log.Add(entry);
        return entry;
    }

    internal bool Recognizes(Entry entry, int ordinal, bool indexOnly = false)
    {
        if (entry.Index > Applied)
            return false;

        var applied = _logs[Leader][entry.Index - 1];
        return ordinal < applied.Results.Length && applied.Results[ordinal] && (indexOnly || ReferenceEquals(entry, applied));
    }

    private static bool HasMajority(int available, int voters) => uint.PopCount(uint.CreateChecked(available & voters)) > uint.PopCount(uint.CreateChecked(voters)) / 2;

    private static void Install(int node, List<Entry> source, int index, List<Entry>[] logs)
    {
        var target = logs[node];
        if (ReferenceEquals(target, source))
            return;

        target.Clear();
        for (var i = 0; i < index; i++)
            target.Add(source[i]);
    }

    private void Install(int node, List<Entry> source, int index) => Install(node, source, index, _logs);

    internal sealed class Entry
    {
        private readonly Func<bool> _first;
        private readonly Func<bool>[] _rest;

        internal Entry(int term, int index, Func<bool> first, Func<bool>[] rest)
        {
            Term = term;
            Index = index;
            _first = first;
            _rest = rest;
            Results = new bool[rest.Length + 1];
        }

        internal int Index { get; }

        internal bool[] Results { get; }

        internal int Term { get; }

        internal bool Apply(int ordinal) => ordinal == 0 ? _first() : _rest[ordinal - 1]();
    }
}

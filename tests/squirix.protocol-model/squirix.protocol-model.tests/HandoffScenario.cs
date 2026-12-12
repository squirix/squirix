using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Runs a single interval handoff on three independently elected and applied Raft logs.</summary>
internal sealed class HandoffScenario
{
    private readonly HandoffLog _source = new();
    private readonly HandoffLog _target = new();
    private readonly HandoffLog _catalog = new();

    internal HandoffScenario()
    {
        _source.Start();
        _target.Start();
        _catalog.Start();
    }

    private enum CommandKind
    {
        Write = 0,
        Freeze = 1,
        Ready = 2,
        CommitHandoff = 3,
        Activate = 4,
    }

    internal int SourceLastIndex => _source.LastIndex;

    internal void Freeze(bool apply = true) => _source.Append(CommandKind.Freeze, apply: apply);

    internal void Stage(bool omitFrozenValue = false)
    {
        if (!TryStage(omitFrozenValue))
            throw new InvalidOperationException("Source must apply the freeze before exporting.");
    }

    internal bool TryStage(bool omitFrozenValue = false)
    {
        var frozen = _source.Applied(CommandKind.Freeze);
        if (frozen.Entry.Index == 0)
            return false;

        var value = _source.Applied(CommandKind.Write).Value;
        _target.Append(CommandKind.Ready, omitFrozenValue ? 0 : value, frozen.Entry);
        return true;
    }

    internal void Decide()
    {
        var frozen = _source.Applied(CommandKind.Freeze);
        var ready = _target.Applied(CommandKind.Ready);
        if (frozen.Entry.Index > 0 && ready.Evidence == frozen.Entry)
            _catalog.Append(CommandKind.CommitHandoff, evidence: ready.Entry);
    }

    internal void Activate()
    {
        var ready = _target.Applied(CommandKind.Ready);
        var decision = _catalog.Applied(CommandKind.CommitHandoff);
        if (decision.Entry.Index > 0 && decision.Evidence == ready.Entry && _target.Applied(CommandKind.Activate).Entry.Index == 0)
            _target.Append(CommandKind.Activate, ready.Value, decision.Entry);
    }

    internal bool CreateAtSource(int value, bool ignoreFence = false)
    {
        if ((!ignoreFence && _source.Applied(CommandKind.Freeze).Entry.Index > 0) || _source.Applied(CommandKind.Write).Value != 0)
            return false;

        _source.Append(CommandKind.Write, value);
        return true;
    }

    internal bool CreateAtTarget(int value)
    {
        var activation = _target.Applied(CommandKind.Activate);
        if (activation.Entry.Index == 0 || activation.Value != 0 || _target.Applied(CommandKind.Write).Value != 0)
            return false;

        _target.Append(CommandKind.Write, value);
        return true;
    }

    internal void OverwriteAtTarget(int value)
    {
        if (_target.Applied(CommandKind.Activate).Entry.Index == 0)
            throw new InvalidOperationException("Target interval must be activated.");
        _target.Append(CommandKind.Write, value);
    }

    internal LogEntry QueueWriteAtSource(int value) => _source.ProposeCommand(CommandKind.Write, value, default);

    internal bool SourceAcknowledges(LogEntry proposal) => _source.IsApplied(proposal);

    internal void RestartSource(bool apply = true)
    {
        _source.LoseLeader();
        _source.ElectSuccessor(apply);
    }

    internal void ApplySource() => _source.ApplyLeader();

    internal int? ReadTarget()
    {
        if (!_target.ConfirmRead())
            return null;

        var activated = _target.Applied(CommandKind.Activate);
        if (activated.Entry.Index == 0)
            return null;

        var updated = _target.Applied(CommandKind.Write);
        return updated.Entry.Index == 0 ? activated.Value : updated.Value;
    }

    internal void RestartLeaders()
    {
        _source.LoseLeader();
        _target.LoseLeader();
        _catalog.LoseLeader();
        _catalog.ElectSuccessor();
        _target.ElectSuccessor();
        _source.ElectSuccessor();
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Command(LogEntry Entry, CommandKind Kind, int Value, LogEntry Evidence);

    private sealed class HandoffLog : ClientHistoryDriver
    {
        private readonly Dictionary<LogEntry, Command> _commands = [];
        private int _leader;
        private int _voter = 1;

        internal HandoffLog()
            : base(BrokenMode.None)
        {
        }

        internal int LastIndex => State.Nodes[_leader].LastLogIndex;

        internal void Start() => Bootstrap();

        internal void Append(CommandKind kind, int value = 0, LogEntry evidence = default, bool apply = true)
        {
            var entry = ProposeCommand(kind, value, evidence);
            Replicate(_leader, _voter, entry.Index);
            Require(State.Nodes[_leader].CommitIndex == entry.Index, "command committed by two voters");
            if (apply)
                Apply(_leader);
        }

        internal LogEntry ProposeCommand(CommandKind kind, int value, LogEntry evidence)
        {
            Propose(_leader);
            var entry = State.Nodes[_leader].LogEntries[^1];
            _commands.Add(entry, new Command(entry, kind, value, evidence));
            return entry;
        }

        internal bool IsApplied(LogEntry entry)
        {
            var leader = State.Nodes[_leader];
            return leader.AppliedIndex >= entry.Index && leader.LogEntries[entry.Index - 1] == entry;
        }

        internal void ApplyLeader() => Apply(_leader);

        internal Command Applied(CommandKind kind)
        {
            var leader = State.Nodes[_leader];
            for (var index = leader.AppliedIndex - 1; index >= 0; index--)
            {
                if (_commands.TryGetValue(leader.LogEntries[index], out var command) && command.Kind == kind)
                    return command;
            }

            return default;
        }

        internal void LoseLeader()
        {
            DropAll();
            Crash(_leader);
        }

        internal void ElectSuccessor(bool apply = true)
        {
            var other = OtherVoter();
            Require(Elect(_voter, other), "elect successor");
            _leader = _voter;
            _voter = other;
            Replicate(_leader, _voter, State.Nodes[_leader].LastLogIndex);
            if (apply)
                Apply(_leader);
        }

        internal bool ConfirmRead()
        {
            Step("invoke interval read", next => next.Nodes[_leader].ReadIndex > 0);
            Deliver(MsgKind.ReadIndexRequest, _leader, _voter);
            Deliver(MsgKind.ReadIndexResponse, _voter, _leader);
            return State.Nodes[_leader].ReadReady;
        }

        private int OtherVoter() => 3 - _leader - _voter;
    }
}

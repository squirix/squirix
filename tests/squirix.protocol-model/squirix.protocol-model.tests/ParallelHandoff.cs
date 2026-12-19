using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Composes independently scheduled catalog and data logs for two slots and a stationary control slot.</summary>
/// <remarks>
/// Each slot has two addressable intervals. Data-group state represents the durable applied projection, while a catalog
/// mirror and client read ticket can lag. A numbered fault removes the corresponding matrix guard for negative controls.
/// </remarks>
internal sealed class ParallelHandoff
{
    private const int Keys = 6;
    private readonly DataGroup[] _data;
    private readonly int[] _owner = [0, 0, 0, 0, 1, 1];
    private readonly int[] _generation = [1, 1, 1, 1, 1, 1];
    private readonly Move?[] _claims = new Move?[3];
    private readonly List<Move> _history = [];
    private readonly int[] _retiredThrough = new int[Keys / 2];
    private readonly List<Effect> _effects = [];
    private readonly int _fault;
    private int _revision;
    private int _collected;
    private int _image;
    private int _tick;

    internal ParallelHandoff(int replicas, int fault = 0)
    {
        _fault = fault;
        Catalog = new RebalanceRaft(replicas);
        Transfers = new TransferProtocol(this);
        Placement = new PlacementProtocol(this);
        _data = [new DataGroup(replicas), new DataGroup(replicas), new DataGroup(replicas)];
        for (var key = 0; key < Keys; key++)
            _data[_owner[key]].Authority[key] = 1;
    }

    internal RebalanceRaft Catalog { get; }

    internal TransferProtocol Transfers { get; }

    internal PlacementProtocol Placement { get; }

    internal int Revision => _revision;

    internal int JournalFloor { get; private set; }

    internal RebalanceRaft Raft(int group) => _data[group].Raft;

    internal int Owner(int key) => _owner[key];

    internal int Generation(int key) => _generation[key];

    internal bool SlotRoutable(int slot) => _owner[slot * 2] == _owner[(slot * 2) + 1];

    internal Move Plan(int key, int target) => new(key, Owner(key), target, Generation(key), ++_tick);

    internal bool Write(int group, int key, int? value) => Raft(group).Append(() => ApplyWrite(group, key, value));

    internal bool ApplyWrite(int group, int key, int? value)
    {
        if (!Authorized(group, key))
            return false;

        _data[group].Values[key] = value;
        _effects.Add(new Effect(_effects.Count + 1, group, key, value));
        return true;
    }

    internal bool AtomicWrite(int group, int key, int other, int value) => Raft(group).Append(() =>
    {
        if (!Broken(14) && (!Authorized(group, key) || !Authorized(group, other)))
            return false;

        var first = ApplyWrite(group, key, value);
        return ApplyWrite(group, other, value) && first;
    });

    internal bool Maintenance(int group, int key, int other)
    {
        return Raft(group).Append(() =>
        {
            if (!Broken(15))
            {
                return Authorized(group, key) && Authorized(group, other) &&
                    ApplyWrite(group, key, null) && ApplyWrite(group, other, null);
            }

            _data[group].Values[key] = null;
            _data[group].Values[other] = null;
            return true;
        });
    }

    internal ReadTicket BeginRead(int group, int key) =>
        new(group, key, Raft(group).Term, Raft(group).Configuration, Generation(key), ++_tick);

    internal ReadProof? Confirm(in ReadTicket read)
    {
        var raft = Raft(read.Group);
        if (!raft.HasQuorum || raft.Term != read.Term || raft.Configuration != read.Configuration)
            return null;

        return new ReadProof(read, raft.Committed, _data[read.Group].Values[read.Key]);
    }

    internal Reply? Lookup(in ReadTicket read, in ReadProof quorum)
    {
        var state = Raft(read.Group);
        var sameView = read == quorum.Request && state.Term == quorum.Request.Term &&
            state.Configuration == quorum.Request.Configuration && Generation(read.Key) == quorum.Request.Generation;
        if (!state.CanServe || state.Applied < quorum.Committed)
            return null;

        if (Broken(21) && !sameView)
            return new Reply(quorum.CachedValue);

        return (sameView && Authorized(read.Group, read.Key)) || Broken(5)
            ? new Reply(_data[read.Group].Values[read.Key])
            : null;
    }

    internal Reply? Read(int group, int key)
    {
        var read = BeginRead(group, key);
        return Confirm(in read) is { } proof ? Lookup(in read, in proof) : null;
    }

    internal int? Increment(int group, int key, int id, int operand)
    {
        var data = _data[group];
        int? result = null;
        _ = data.Raft.Append(() =>
        {
            if (!Authorized(group, key))
                return false;

            if (!Broken(13) && (!Broken(22) || id > _collected) && data.Results.TryGetValue((key, id), out var prior))
            {
                if (prior.Operand == operand)
                    result = prior.Result;

                return result != null;
            }

            if (id <= _collected && !Broken(22))
                return false;

            var value = data.Values[key].GetValueOrDefault() + operand;
            data.Results[(key, id)] = (operand, value);
            result = value;
            return ApplyWrite(group, key, value);
        });
        return result;
    }

    internal void CollectOutcomes(int id)
    {
        _collected = id;
        foreach (var group in _data)
        {
            var keys = new List<(int Key, int Id)>(group.Results.Keys);
            foreach (var key in CollectionsMarshal.AsSpan(keys))
            {
                if (key.Id <= id)
                    _ = group.Results.Remove(key);
            }
        }
    }

    internal bool RestoreOldSnapshot(int group, int key, int generation, int value, bool expiration = false)
    {
        if ((generation < Generation(key) || _data[group].Values[key] == null) &&
            !Broken(expiration ? 23 : 10))
            return false;

        _data[group].Values[key] = value;
        return true;
    }

    internal bool Expire(int group, int key, int deadline, int trustedTime, int localTime) =>
        (Broken(23) ? localTime : trustedTime) >= deadline && Write(group, key, null);

    internal bool Broken(int row) => _fault == row;

    private bool Authorized(int group, int key)
    {
        var state = _data[group];
        return state.Authority[key] > 0 && state.Authority[key] > state.Revoked[key] && state.Fence[key] == 0;
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct ReadTicket(int Group, int Key, int Term, int Configuration, int Generation, int Invocation);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct ReadProof(ReadTicket Request, int Committed, int? CachedValue);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Reply(int? Value);

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Effect(int Index, int Group, int Key, int? Value);

    internal sealed class PlacementProtocol
    {
        private readonly ParallelHandoff _model;

        internal PlacementProtocol(ParallelHandoff model)
        {
            _model = model;
        }

        internal bool Claim(params Move[] moves)
        {
            var items = new Func<bool>[moves.Length];
            for (var i = 0; i < items.Length; i++)
            {
                var move = moves[i];
                items[i] = Reservation(move);
            }

            return _model.Catalog.Append(items);
        }

        internal bool TerminateRange(Move first, Move last) => _model.Broken(3) ? last.Activated : first.Activated && last.Activated;

        internal bool PublishPlan(int revision, int observedOwner, int key) => _model.Catalog.Append(() =>
        {
            if (revision != _model._revision && !_model.Broken(2))
                return false;

            _model._owner[key] = observedOwner;
            return true;
        });

        internal bool Collect(Move move) => _model.Catalog.Append(() =>
        {
            if (!move.Released || _model._claims[move.Key / 2] != null)
                return false;

            var slot = move.Key / 2;
            _model._retiredThrough[slot] = Math.Max(_model._retiredThrough[slot], move.Id);
            return _model._history.Remove(move);
        });

        internal bool ReplayAfterCollection(Move move) => _model.Catalog.Append(() =>
        {
            var slot = move.Key / 2;
            if (_model._claims[slot] != null || (!_model.Broken(16) && move.Id <= _model._retiredThrough[slot]))
                return false;

            _model._owner[move.Key] = move.Source;
            return true;
        });

        private Func<bool> Reservation(Move move) => () => ApplyClaim(move);

        private bool ApplyClaim(Move move)
        {
            var current = _model._claims[move.Key / 2];
            if (move.Source == move.Target || _model.Generation(move.Key) != move.Epoch ||
                (!_model.Broken(1) && !_model.Broken(3) && current != null))
                return false;

            _model._claims[move.Key / 2] = move;
            _model._history.Add(move);
            _model._revision++;
            return true;
        }
    }

    internal sealed class TransferProtocol
    {
        private readonly ParallelHandoff _model;

        internal TransferProtocol(ParallelHandoff model)
        {
            _model = model;
        }

        internal bool Freeze(Move move) => _model.Raft(move.Source).Append(() =>
        {
            if ((!Current(move) && !_model.Broken(6)) || _model.Owner(move.Key) != move.Source ||
                move.Fence != 0 || (move.Decision != 0 && !_model.Broken(6)))
                return false;

            _model._data[move.Source].Fence[move.Key] = move.Id;
            move.Fence = _model._effects.Count + 1;
            return true;
        });

        internal void Pin(Move move)
        {
            move.Pin = _model._effects.Count;
            move.Base = _model._data[move.Source].Values[move.Key];
            move.Image = ++_model._image;
        }

        internal void CompactJournal()
        {
            _model.JournalFloor = _model._effects.Count;
            if (_model.Broken(11))
                return;

            foreach (var move in CollectionsMarshal.AsSpan(_model._history))
            {
                if (move.Pin >= 0 && !move.Activated && move.Decision != -1)
                    _model.JournalFloor = Math.Min(_model.JournalFloor, move.Pin);
            }
        }

        internal bool Seal(Move move, int image = 0, bool copyToQuorum = true) => _model.Raft(move.Target).Append(() =>
        {
            if (!Current(move) || move.Fence == 0 || (!copyToQuorum && !_model.Broken(24)) ||
                (move.Pin >= 0 && (_model.JournalFloor > move.Pin || (move.Image != image && !_model.Broken(20)))))
                return false;

            var source = _model._data[move.Source];
            move.Value = move.Pin < 0 ? source.Values[move.Key] : ReadImage(move, image);

            CopyResults(source, move);
            move.Seal = new SealProof(
                move.Id,
                move.Epoch,
                move.Fence,
                move.Image,
                _model.Raft(move.Source).Configuration,
                _model.Raft(move.Target).Configuration,
                move.Value);
            move.DurableCopies = copyToQuorum ? _model.Raft(move.Target).ContactedVoters : 1 << _model.Raft(move.Target).Leader;
            return true;
        });

        internal bool Decide(Move move, Move proof) => Decide(move, proof.Seal);

        internal bool Decide(Move move, SealProof? proof) => _model.Catalog.Append(() =>
        {
            if (!Current(move) || move.Decision != 0 || proof == null || (move.Seal != proof && !_model.Broken(7)))
                return false;

            move.Decision = 1;
            return true;
        });

        internal bool Abort(Move move) => _model.Catalog.Append(() =>
        {
            if (!Current(move) || move.Decision != 0)
                return false;

            move.Decision = -1;
            return true;
        });

        internal bool Invalidate(Move move) => _model.Raft(move.Target).Append(() =>
        {
            if (move.Decision != -1)
                return false;

            move.Invalidated = true;
            return true;
        });

        internal bool Reopen(Move move) => _model.Raft(move.Source).Append(() =>
        {
            if (move.Decision != -1 || (!move.Invalidated && !_model.Broken(6)) ||
                (_model._data[move.Source].Fence[move.Key] != move.Id && _model._data[move.Source].Fence[move.Key] != 0))
                return false;

            _model._data[move.Source].Fence[move.Key] = 0;
            _model._claims[move.Key / 2] = null;
            return true;
        });

        internal bool Prepare(Move move) => _model.Raft(move.Target).Append(() =>
        {
            if (move.Decision != 1 || move.Activated || move.Seal == null)
                return false;

            move.PreparedRoot = [.. _model._data[move.Target].Values];
            return true;
        });

        internal bool Activate(Move move, bool partial = false) => _model.Raft(move.Target).Append(() =>
        {
            if (!Current(move) || move.Decision != 1 || move.PreparedRoot == null || (move.DurableCopies & _model.Raft(move.Target).ContactedVoters) == 0)
                return false;

            var target = _model._data[move.Target];
            if (partial && !_model.Broken(8))
                return false;

            if (_model.Broken(17))
                target.Values = move.PreparedRoot;

            target.Values[move.Key] = partial ? null : move.Value;
            foreach (var receipt in move.Results)
                target.Results[(move.Key, receipt.Key)] = receipt.Value;

            _model._generation[move.Key]++;
            _model._owner[move.Key] = move.Target;
            target.Authority[move.Key] = _model.Generation(move.Key);
            target.Fence[move.Key] = 0;
            move.Activated = true;
            return true;
        });

        internal bool Release(Move move) => _model.Raft(move.Source).Append(() =>
        {
            if (!move.Activated || (!_model.Broken(12) && (move.Released || _model._data[move.Source].Authority[move.Key] != move.Epoch)))
                return false;

            var source = _model._data[move.Source];
            if (!_model.Broken(19))
                source.Revoked[move.Key] = move.Epoch;

            source.Fence[move.Key] = 0;
            source.Values[move.Key] = null;
            move.Released = true;
            if (ReferenceEquals(_model._claims[move.Key / 2], move))
                _model._claims[move.Key / 2] = null;

            return true;
        });

        internal bool TryRecover(Move move)
        {
            return move.Released || (move.Decision == -1
                ? Invalidate(move) && Reopen(move)
                : (move.Decision != 0 || (FenceAndSeal(move) && Decide(move, move))) &&
                    (move.Activated || (Prepare(move) && Activate(move))) && Release(move));
        }

        private static void CopyResults(DataGroup source, Move move)
        {
            foreach (var entry in source.Results)
            {
                if (entry.Key.Key == move.Key)
                    move.Results[entry.Key.Id] = entry.Value;
            }
        }

        private bool FenceAndSeal(Move move) => (move.Fence != 0 || Freeze(move)) && Seal(move, move.Image);

        private int? ReadImage(Move move, int image)
        {
            var value = move.Base;
            if (image != move.Image)
                return value;

            foreach (ref readonly var effect in CollectionsMarshal.AsSpan(_model._effects))
            {
                if (effect.Index > move.Pin && effect.Index < move.Fence && effect.Group == move.Source && effect.Key == move.Key)
                    value = effect.Value;
            }

            return value;
        }

        private bool Current(Move move) => ReferenceEquals(_model._claims[move.Key / 2], move);
    }

    internal sealed record SealProof(int Attempt, int Epoch, int Fence, int Image, int SourceConfiguration, int TargetConfiguration, int? Content);

    internal sealed class Move
    {
        internal Move(int key, int source, int target, int epoch, int id)
        {
            Key = key;
            Source = source;
            Target = target;
            Epoch = epoch;
            Id = id;
        }

        internal int Key { get; }

        internal int Source { get; }

        internal int Target { get; }

        internal int Epoch { get; }

        internal int Id { get; }

        internal int? Value { get; set; }

        internal int Fence { get; set; }

        internal int Decision { get; set; }

        internal bool Activated { get; set; }

        internal bool Released { get; set; }

        internal bool Invalidated { get; set; }

        internal SealProof? Seal { get; set; }

        internal int DurableCopies { get; set; }

        internal int Pin { get; set; } = -1;

        internal int Image { get; set; }

        internal int? Base { get; set; }

        internal int?[]? PreparedRoot { get; set; }

        internal Dictionary<int, (int Operand, int Result)> Results { get; } = [];

        internal void LoseStageOn(int node) => DurableCopies &= ~(1 << node);
    }

    private sealed class DataGroup
    {
        internal DataGroup(int replicas)
        {
            Raft = new RebalanceRaft(replicas);
        }

        internal RebalanceRaft Raft { get; }

        internal int[] Authority { get; } = new int[Keys];

        internal int[] Revoked { get; } = new int[Keys];

        internal int[] Fence { get; } = new int[Keys];

        internal int?[] Values { get; set; } = new int?[Keys];

        internal Dictionary<(int Key, int Id), (int Operand, int Result)> Results { get; } = [];
    }
}

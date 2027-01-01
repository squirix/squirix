using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Composes independently scheduled catalog and data logs for two ranges and a stationary control range.</summary>
/// <remarks>
/// Each exercised range contains two tuples sharing one key hash. Data-group state represents the durable applied projection, while a catalog
/// mirror and client read ticket can lag. A numbered fault removes the corresponding matrix guard for negative controls.
/// </remarks>
internal sealed class ParallelHandoff
{
    private const int Keys = 6;
    private readonly Move?[] _claims;
    private readonly DataGroup[] _data;
    private readonly List<Effect> _effects = [];
    private readonly int _fault;
    private readonly ulong[] _generation = new ulong[Keys];
    private readonly List<Move> _history = [];
    private readonly RangeLayout _layout;
    private readonly int[] _owner = new int[Keys];
    private readonly int[] _retiredThrough;
    private int _collected;
    private int _image;
    private int _tick;

    internal ParallelHandoff(int replicas, int fault = 0, GeometrySpan[]? geometry = null)
    {
        _layout = new RangeLayout(geometry);
        _claims = new Move?[_layout.Count];
        _retiredThrough = new int[_layout.Count];
        _fault = fault;
        Catalog = new RebalanceRaft(replicas);
        Transfers = new TransferProtocol(this);
        Placement = new PlacementProtocol(this);
        _data = [new DataGroup(replicas), new DataGroup(replicas), new DataGroup(replicas)];
        for (var key = 0; key < Keys; key++)
        {
            var span = _layout.AtKey(key);
            _owner[key] = _layout.OwnerIndex(span.Owner);
            _generation[key] = span.Epoch;
            _data[_owner[key]].Authority[key] = span.Epoch;
        }
    }

    internal RebalanceRaft Catalog { get; }

    internal int JournalFloor { get; private set; }

    internal PlacementProtocol Placement { get; }

    internal int Revision { get; private set; }

    internal TransferProtocol Transfers { get; }

    internal static GeometrySpan[] BaseRanges() =>
    [
        new(RangeLayout.MakeId(1), 0, 1UL << 62, RangeLayout.MakeId(10), 1),
        new(RangeLayout.MakeId(2), 1UL << 62, 1UL << 63, RangeLayout.MakeId(10), 1),
        new(RangeLayout.MakeId(3), 1UL << 63, (UInt128)1 << 64, RangeLayout.MakeId(11), 1),
    ];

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

    internal ReadTicket BeginRead(int group, int key) => new(group, key, Raft(group).Term, Raft(group).Configuration, Generation(key), ++_tick);

    internal bool Broken(int row) => _fault == row;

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

    internal ReadProof? Confirm(in ReadTicket read)
    {
        var raft = Raft(read.Group);
        if (!raft.HasQuorum || raft.Term != read.Term || raft.Configuration != read.Configuration)
            return null;

        return new ReadProof(read, raft.Committed, _data[read.Group].Values[read.Key]);
    }

    internal bool Expire(int group, int key, int deadline, int trustedTime, int localTime) => (Broken(23) ? localTime : trustedTime) >= deadline && Write(group, key, null);

    internal ulong Generation(int key) => _generation[key];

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

    internal Reply? Lookup(in ReadTicket read, in ReadProof quorum)
    {
        var state = Raft(read.Group);
        var sameView = read == quorum.Request && state.Term == quorum.Request.Term && state.Configuration == quorum.Request.Configuration &&
                       Generation(read.Key) == quorum.Request.Generation;
        if (!state.CanServe || state.Applied < quorum.Committed)
            return null;

        if (Broken(21) && !sameView)
            return new Reply(quorum.CachedValue);

        return (sameView && Authorized(read.Group, read.Key)) || Broken(5) ? new Reply(_data[read.Group].Values[read.Key]) : null;
    }

    internal bool Maintenance(int group, int key, int other)
    {
        return Raft(group).Append(() =>
        {
            if (!Broken(15))
                return Authorized(group, key) && Authorized(group, other) && ApplyWrite(group, key, null) && ApplyWrite(group, other, null);

            _data[group].Values[key] = null;
            _data[group].Values[other] = null;
            return true;
        });
    }

    internal int Owner(int key) => _owner[key];

    internal Move Plan(int key, int target)
    {
        var batch = _layout.NextBatch(key, target);
        return new Move(key, Owner(key), target, Generation(key), ++_tick, batch);
    }

    internal RebalanceRaft Raft(int group) => _data[group].Raft;

    internal bool RangeRoutable(int key) => _layout.RangeRoutable(key);

    internal Reply? Read(int group, int key)
    {
        var read = BeginRead(group, key);
        return Confirm(in read) is { } proof ? Lookup(in read, in proof) : null;
    }

    internal bool RestoreOldSnapshot(int group, int key, ulong generation, int value, bool expiration = false)
    {
        if ((generation < Generation(key) || _data[group].Values[key] == null) && !Broken(expiration ? 23 : 10))
            return false;

        _data[group].Values[key] = value;
        return true;
    }

    internal bool Write(int group, int key, int? value) => Raft(group).Append(() => ApplyWrite(group, key, value));

    private bool Authorized(int group, int key)
    {
        var state = _data[group];
        return state.Authority[key] > 0 && state.Authority[key] > state.Revoked[key] && state.Fence[key] == 0;
    }

    internal readonly record struct Cursor(ulong Hash, string Cache, string Key) : IComparable<Cursor>
    {
        public static bool operator >(in Cursor left, in Cursor right)
        {
            return left.CompareTo(right) > 0;
        }

        public static bool operator >=(in Cursor left, in Cursor right)
        {
            return left.CompareTo(right) >= 0;
        }

        public static bool operator <(in Cursor left, in Cursor right)
        {
            return left.CompareTo(right) < 0;
        }

        public static bool operator <=(in Cursor left, in Cursor right)
        {
            return left.CompareTo(right) <= 0;
        }

        public int CompareTo(Cursor other)
        {
            var order = Hash.CompareTo(other.Hash);
            if (order != 0)
                return order;
            order = Encoding.UTF8.GetBytes(Cache).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(other.Cache));
            return order != 0 ? order : Encoding.UTF8.GetBytes(Key).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(other.Key));
        }
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct ReadProof(ReadTicket Request, int Committed, int? CachedValue);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct ReadTicket(int Group, int Key, int Term, int Configuration, ulong Generation, int Invocation);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Reply(int? Value);

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Effect(int Index, int Group, int Key, int? Value);

    internal sealed record Batch(GeometrySpan Parent, Cursor? After, Cursor? Through, Guid Target);

    internal sealed record SealProof(int Attempt, Batch Batch, ulong Epoch, int Fence, int Image, int SourceConfiguration, int TargetConfiguration, int? Content);

    internal sealed class Move
    {
        internal Move(int key, int source, int target, ulong epoch, int id, Batch batch)
        {
            Batch = batch;
            Key = key;
            Source = source;
            Target = target;
            Epoch = epoch;
            Id = id;
        }

        internal bool Activated { get; set; }

        internal int? Base { get; set; }

        internal Batch Batch { get; }

        internal int Decision { get; set; }

        internal int DurableCopies { get; set; }

        internal ulong Epoch { get; }

        internal int Fence { get; set; }

        internal int Id { get; }

        internal int Image { get; set; }

        internal bool Invalidated { get; set; }

        internal int Key { get; }

        internal int Pin { get; set; } = -1;

        internal int?[]? PreparedRoot { get; set; }

        internal bool Released { get; set; }

        internal Dictionary<int, (int Operand, int Result)> Results { get; } = [];

        internal SealProof? Seal { get; set; }

        internal int Source { get; }

        internal int Target { get; }

        internal int? Value { get; set; }

        internal void LoseStageOn(int node) => DurableCopies &= ~(1 << node);
    }

    internal sealed class PlacementProtocol
    {
        private readonly ParallelHandoff _model;

        internal PlacementProtocol(ParallelHandoff model)
        {
            _model = model;
        }

        internal bool Claim(Move first, params ReadOnlySpan<Move> rest)
        {
            if (rest.IsEmpty)
                return _model.Catalog.Append(Reservation(first));

            var items = new Func<bool>[rest.Length];
            for (var i = 0; i < rest.Length; i++)
                items[i] = Reservation(rest[i]);

            return _model.Catalog.Append(Reservation(first), items);
        }

        internal bool Collect(Move move) => _model.Catalog.Append(() =>
        {
            if (!move.Released || _model._claims[_model._layout.RangeOf(move.Key)] != null)
                return false;

            var range = _model._layout.RangeOf(move.Key);
            _model._retiredThrough[range] = Math.Max(_model._retiredThrough[range], move.Id);
            return _model._history.Remove(move);
        });

        internal bool PublishPlan(int revision, int observedOwner, int key) => _model.Catalog.Append(() =>
        {
            if (revision != _model.Revision && !_model.Broken(2))
                return false;

            _model._owner[key] = observedOwner;
            return true;
        });

        internal bool ReplayAfterCollection(Move move) => _model.Catalog.Append(() =>
        {
            var range = _model._layout.RangeOf(move.Key);
            if (_model._claims[range] != null || (!_model.Broken(16) && move.Id <= _model._retiredThrough[range]))
                return false;

            _model._owner[move.Key] = move.Source;
            return true;
        });

        internal bool TerminateRange(Move first, Move last) => _model.Broken(3) ? last.Activated : first.Activated && last.Activated;

        private bool ApplyClaim(Move move)
        {
            var range = _model._layout.RangeOf(move.Key);
            var current = _model._claims[range];
            if (move.Source == move.Target || move.Epoch == ulong.MaxValue || _model.Generation(move.Key) != move.Epoch || _model.Owner(move.Key) != move.Source ||
                !_model._layout.Matches(move) || (!_model.Broken(1) && !_model.Broken(3) && current != null))
                return false;

            _model._claims[range] = move;
            _model._history.Add(move);
            _model.Revision++;
            return true;
        }

        private Func<bool> Reservation(Move move) => () => ApplyClaim(move);
    }

    internal sealed class TransferProtocol
    {
        private readonly ParallelHandoff _model;

        internal TransferProtocol(ParallelHandoff model)
        {
            _model = model;
        }

        internal bool Abort(Move move) => _model.Catalog.Append(() =>
        {
            if (!Current(move) || move.Decision != 0)
                return false;

            move.Decision = -1;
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
            _model._layout.Publish(move, ref _model._tick);
            target.Authority[move.Key] = _model.Generation(move.Key);
            target.Fence[move.Key] = 0;
            move.Activated = true;
            return true;
        });

        internal void CompactJournal()
        {
            _model.JournalFloor = _model._effects.Count;
            if (_model.Broken(11))
                return;

            foreach (var move in CollectionsMarshal.AsSpan(_model._history))
            {
                if (move is { Pin: >= 0, Activated: false } && move.Decision != -1)
                    _model.JournalFloor = Math.Min(_model.JournalFloor, move.Pin);
            }
        }

        internal bool Decide(Move move, Move proof) => Decide(move, proof.Seal);

        internal bool Decide(Move move, SealProof? proof) => _model.Catalog.Append(() =>
        {
            if (!Current(move) || move.Decision != 0 || proof == null || (move.Seal != proof && !_model.Broken(7)))
                return false;

            move.Decision = 1;
            return true;
        });

        internal bool Freeze(Move move) => _model.Raft(move.Source).Append(() =>
        {
            if ((!Current(move) && !_model.Broken(6)) || _model.Owner(move.Key) != move.Source || move.Fence != 0 || (move.Decision != 0 && !_model.Broken(6)))
                return false;

            _model._data[move.Source].Fence[move.Key] = move.Id;
            move.Fence = _model._effects.Count + 1;
            return true;
        });

        internal bool Invalidate(Move move) => _model.Raft(move.Target).Append(() =>
        {
            if (move.Decision != -1)
                return false;

            move.Invalidated = true;
            return true;
        });

        internal void Pin(Move move)
        {
            move.Pin = _model._effects.Count;
            move.Base = _model._data[move.Source].Values[move.Key];
            move.Image = ++_model._image;
        }

        internal bool Prepare(Move move) => _model.Raft(move.Target).Append(() =>
        {
            if (move.Decision != 1 || move.Activated || move.Seal == null)
                return false;

            move.PreparedRoot = [.. _model._data[move.Target].Values];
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
            var range = _model._layout.RangeOf(move.Key);
            if (ReferenceEquals(_model._claims[range], move))
                _model._claims[range] = null;

            return true;
        });

        internal bool Reopen(Move move) => _model.Raft(move.Source).Append(() =>
        {
            if (move.Decision != -1 || (!move.Invalidated && !_model.Broken(6)) ||
                (_model._data[move.Source].Fence[move.Key] != move.Id && _model._data[move.Source].Fence[move.Key] != 0))
                return false;

            _model._data[move.Source].Fence[move.Key] = 0;
            _model._claims[_model._layout.RangeOf(move.Key)] = null;
            return true;
        });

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
                move.Batch,
                move.Epoch,
                move.Fence,
                move.Image,
                _model.Raft(move.Source).Configuration,
                _model.Raft(move.Target).Configuration,
                move.Value);
            move.DurableCopies = copyToQuorum ? _model.Raft(move.Target).ContactedVoters : 1 << _model.Raft(move.Target).Leader;
            return true;
        });

        internal bool TryRecover(Move move)
        {
            return move.Released || (move.Decision == -1
                ? Invalidate(move) && Reopen(move)
                : (move.Decision != 0 || (FenceAndSeal(move) && Decide(move, move))) && (move.Activated || (Prepare(move) && Activate(move))) && Release(move));
        }

        private static void CopyResults(DataGroup source, Move move)
        {
            foreach (var entry in source.Results)
            {
                if (entry.Key.Key == move.Key)
                    move.Results[entry.Key.Id] = entry.Value;
            }
        }

        private bool Current(Move move) => ReferenceEquals(_model._claims[_model._layout.RangeOf(move.Key)], move) && _model._layout.Matches(move);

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
    }

    private sealed class DataGroup
    {
        internal DataGroup(int replicas)
        {
            Raft = new RebalanceRaft(replicas);
        }

        internal ulong[] Authority { get; } = new ulong[Keys];

        internal int[] Fence { get; } = new int[Keys];

        internal RebalanceRaft Raft { get; }

        internal Dictionary<(int Key, int Id), (int Operand, int Result)> Results { get; } = [];

        internal ulong[] Revoked { get; } = new ulong[Keys];

        internal int?[] Values { get; set; } = new int?[Keys];
    }

    private sealed class RangeLayout
    {
        private readonly Cursor?[] _after;
        private readonly Guid[] _destination;
        private readonly Guid[] _groups;
        private readonly HashSet<Guid> _lineages = [];
        private readonly GeometrySpan[] _ranges;
        private readonly Cursor[] _tuples = new Cursor[Keys];

        internal RangeLayout(GeometrySpan[]? geometry)
        {
            _ranges = geometry == null ? BaseRanges() : [.. geometry];
            _ = new RangeGeometryTrace(_ranges);
            _after = new Cursor?[_ranges.Length];
            _destination = new Guid[_ranges.Length];
            foreach (var span in _ranges)
                _ = _lineages.Add(span.Id);
            _groups = BindTuples(_ranges);
        }

        internal int Count => _ranges.Length;

        internal static Guid MakeId(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

        internal GeometrySpan AtKey(int key) => _ranges[RangeOf(key)];

        internal bool Matches(Move move)
        {
            var range = RangeOf(move.Key);
            var batch = move.Batch;
            if (batch.Parent != _ranges[range] || batch.Parent.Owner != _groups[move.Source] || batch.Parent.Epoch != move.Epoch || batch.Target != _groups[move.Target] ||
                batch.After != _after[range] || (batch.After != null && batch.Target != _destination[range]))
                return false;

            // Every model batch carries exactly one tuple. No missing prefix or extra tuple may hide in the interval.
            var matched = false;
            for (var i = 0; i < Keys; i++)
            {
                var tuple = _tuples[i];
                if (tuple.Hash < batch.Parent.Start || tuple.Hash >= batch.Parent.End || (batch.After is { } lower && tuple.CompareTo(lower) <= 0) ||
                    (batch.Through is { } upper && tuple.CompareTo(upper) > 0))
                    continue;
                if (i != move.Key || (batch.Through != null && batch.Through != tuple))
                    return false;
                matched = true;
            }

            return matched;
        }

        internal Batch NextBatch(int key, int target)
        {
            var range = RangeOf(key);
            var cursor = _tuples[key];
            var more = false;
            foreach (var other in _tuples)
            {
                if (other.Hash == cursor.Hash && other.CompareTo(cursor) > 0)
                {
                    more = true;
                    break;
                }
            }

            return new Batch(_ranges[range], _after[range], more ? cursor : null, _groups[target]);
        }

        internal int OwnerIndex(Guid owner) => Array.IndexOf(_groups, owner);

        internal void Publish(Move move, ref int tick)
        {
            var range = RangeOf(move.Key);
            _after[range] = move.Batch.Through;
            _destination[range] = move.Batch.Target;
            if (_after[range] != null)
                return;

            Guid next;
            do
                next = MakeId(checked(100 + ++tick));
            while (!_lineages.Add(next));
            _ranges[range] = move.Batch.Parent with { Id = next, Epoch = checked(move.Epoch + 1), Owner = move.Batch.Target };
        }

        internal int RangeOf(int key)
        {
            var hash = _tuples[key].Hash;
            for (var i = 0; i < _ranges.Length; i++)
            {
                if (_ranges[i].Start <= hash && hash < _ranges[i].End)
                    return i;
            }

            return -1;
        }

        internal bool RangeRoutable(int key) => _after[RangeOf(key)] == null;

        private static List<(GeometrySpan Span, string Key, ulong Hash)> Candidates(GeometrySpan[] ranges)
        {
            // Independent XXH3 vectors shared with tests/shared/RangePartitionerTests.cs.
            (string Key, ulong Hash)[] vectors =
            [
                ("x{a}", 0x2D88A268C172E7DBUL), ("abc", 0x78AF5F94892F3950UL), ("a", 0xE6C632B61E964E1FUL),
                (" Русский ", 0x020810BB5CE2AC37UL), ("{a}", 0xA40F7D1E8B07CD66UL), ("y{a}", 0xA6014D9CF4CBAE91UL),
                ("é", 0xF7940A006CF10CB3UL), ("e\u0301", 0xDC0BA6F9447885A8UL), ("🍒", 0x95BA0995BB81CC48UL),
            ];
            var candidates = new List<(GeometrySpan Span, string Key, ulong Hash)>();
            foreach (var span in ranges)
                foreach (var (key, hash) in vectors)
                {
                    if (hash < span.Start || hash >= span.End)
                        continue;
                    candidates.Add((span, key, hash));
                    break;
                }

            return candidates;
        }

        private Guid Alternate()
        {
            var alternate = 12;
            while (HasOwner(MakeId(alternate)))
                alternate++;
            return MakeId(alternate);
        }

        private Guid[] BindTuples(GeometrySpan[] ranges)
        {
            var candidates = Candidates(ranges);
            foreach (ref readonly var first in CollectionsMarshal.AsSpan(candidates))
                foreach (ref readonly var second in CollectionsMarshal.AsSpan(candidates))
                {
                    if (first.Span.Id == second.Span.Id || first.Span.Owner != second.Span.Owner)
                        continue;
                    foreach (ref readonly var control in CollectionsMarshal.AsSpan(candidates))
                    {
                        if (control.Span.Owner == first.Span.Owner)
                            continue;
                        Bind(0, first.Key, first.Hash);
                        Bind(2, second.Key, second.Hash);
                        Bind(4, control.Key, control.Hash);
                        return [first.Span.Owner, control.Span.Owner, Alternate()];
                    }
                }

            throw new ArgumentException("The schedule needs two source ranges and a different owner's control range with mapped keys.", nameof(ranges));

            void Bind(int index, string key, ulong hash)
            {
                _tuples[index] = new Cursor(hash, "cache", key);
                _tuples[index + 1] = new Cursor(hash, "other", key);
            }
        }

        private bool HasOwner(Guid owner)
        {
            foreach (var span in _ranges)
            {
                if (span.Owner == owner)
                    return true;
            }

            return false;
        }
    }
}

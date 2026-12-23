using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>
/// Independent single-namespace replay of durable grant facts. Replay the durable prefix into a fresh instance after a crash.
/// Occupied moves use one key per modeled grant. The full range trace proves that the matching fence and seal were applied.
/// </summary>
internal sealed class RangeGrantTrace
{
    private readonly string _cache;
    private readonly ulong _configuration;
    private readonly int _capacity;
    private readonly Dictionary<Guid, int> _grants = [];
    private readonly Dictionary<Guid, ulong> _revisions = [];
    private readonly Dictionary<string, Guid> _owners;
    private readonly Dictionary<Guid, RangeGrantMove> _moves = [];
    private readonly HashSet<(Guid Attempt, RangeGrantStep Step)> _facts = [];
    private readonly HashSet<Guid> _retired = [];

    internal RangeGrantTrace(string cache, int capacity, ulong configuration, Guid initialGroup)
    {
        ArgumentException.ThrowIfNullOrEmpty(cache);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfZero(configuration);
        if (initialGroup == Guid.Empty)
            throw new ArgumentException("Invalid initial grant.", nameof(initialGroup));

        _owners = [with(StringComparer.Ordinal)];
        _cache = cache;
        _configuration = configuration;
        _capacity = capacity;
        _grants.Add(initialGroup, capacity);
    }

    internal RangeGrantTrace(string cache, int capacity, ulong configuration, Guid initialGroup, params string[] keys)
        : this(cache, capacity, configuration, initialGroup)
    {
        AddInitialKeys(initialGroup, keys.AsSpan(0, keys.Length));
    }

    internal RangeGrantTrace(string cache, int capacity, ulong configuration, Guid initialGroup, params ReadOnlySpan<string> keys)
        : this(cache, capacity, configuration, initialGroup)
    {
        AddInitialKeys(initialGroup, keys);
    }

    internal int Transit { get; private set; }

    internal int Balance(Guid group) => _grants.GetValueOrDefault(group);

    internal bool Owns(Guid group, string key) => _owners.TryGetValue(key, out var owner) && owner == group;

    internal bool Retire(Guid group)
    {
        if (group == Guid.Empty || Balance(group) != 0 || !_revisions.ContainsKey(group))
            return false;

        foreach (var move in _moves.Values)
        {
            if ((move.Donor == group || move.Recipient == group) && !Settled(move.Attempt))
                return false;
        }

        return _retired.Add(group);
    }

    /// <summary>Only an exact replay of a previously applied fact is a no-op. An observed extra credit still fails Matches.</summary>
    /// <param name="move">Transfer intent.</param>
    /// <param name="step">Observed grant transition.</param>
    /// <returns>Whether the model accepted the transition.</returns>
    internal bool Apply(RangeGrantMove move, RangeGrantStep step)
    {
        if (!_moves.TryGetValue(move.Attempt, out var original))
            return step == RangeGrantStep.Reserve && Reserve(move);
        if (original != move)
            return false;
        if (Has(move.Attempt, step))
            return true;
        if (Settled(move.Attempt))
            return false;

        var id = move.Attempt;
        var debited = Has(id, RangeGrantStep.Debit);
        var aborted = Has(id, RangeGrantStep.Abort);
        var committed = Has(id, RangeGrantStep.Commit);
        switch (step)
        {
            case RangeGrantStep.Freeze when move.Key != null && !aborted:
                break;
            case RangeGrantStep.Debit when !aborted && (move.Key == null || Has(id, RangeGrantStep.Freeze)):
                _grants[move.Donor] = Balance(move.Donor) - move.Units;
                Transit += move.Units;
                if (move.Key != null)
                    _ = _owners.Remove(move.Key);
                break;
            case RangeGrantStep.Seal when move.Key != null && debited && !aborted:
                break;
            case RangeGrantStep.Commit when debited && !aborted && (move.Key == null || Has(id, RangeGrantStep.Seal)):
                break;
            case RangeGrantStep.Abort when !committed:
                break;
            case RangeGrantStep.Credit when committed:
                Settle(move, move.Recipient);
                break;
            case RangeGrantStep.Refund when aborted && debited:
                Settle(move, move.Donor);
                break;
            case RangeGrantStep.Freeze:
            case RangeGrantStep.Debit:
            case RangeGrantStep.Seal:
            case RangeGrantStep.Commit:
            case RangeGrantStep.Abort:
            case RangeGrantStep.Credit:
            case RangeGrantStep.Refund:
            case RangeGrantStep.Reserve:
            default:
                return false;
        }

        return _facts.Add((id, step));
    }

    internal bool Matches(int transit, int unassigned, IReadOnlyDictionary<Guid, int> groups)
    {
        if (transit != Transit || unassigned != Balance(Guid.Empty))
            return false;

        var total = 0L + transit + unassigned;
        foreach (var (group, amount) in groups)
        {
            if (group == Guid.Empty || _retired.Contains(group) || amount != Balance(group))
                return false;
            total += amount;
        }

        return total == _capacity;
    }

    private static void ValidateKey(string key) => ArgumentException.ThrowIfNullOrEmpty(key);

    private void AddInitialKeys(Guid initialGroup, ReadOnlySpan<string> keys)
    {
        if (keys.Length > _capacity)
            throw new ArgumentException("Invalid initial grant.", nameof(initialGroup));

        foreach (var key in keys)
        {
            ValidateKey(key);
            _owners.Add(key, initialGroup);
        }
    }

    private bool Reserve(RangeGrantMove move)
    {
        if (!string.Equals(move.Cache, _cache, StringComparison.Ordinal) || move.Attempt == Guid.Empty || move.Configuration != _configuration ||
            move.Donor == move.Recipient || _retired.Contains(move.Donor) || _retired.Contains(move.Recipient) ||
            move.Units <= 0 || move.Units > Balance(move.Donor) ||
            move.DonorRevision != _revisions.GetValueOrDefault(move.Donor) || move.DonorRevision == ulong.MaxValue ||
            move.RecipientRevision != _revisions.GetValueOrDefault(move.Recipient) || move.RecipientRevision == ulong.MaxValue)
            return false;

        var available = Balance(move.Donor);
        foreach (var owner in _owners.Values)
        {
            if (owner == move.Donor)
                available--;
        }

        if (move.Key == null ? available < move.Units : move.Units != 1 || move.Recipient == Guid.Empty || !Owns(move.Donor, move.Key))
            return false;

        foreach (var pending in _moves.Values)
        {
            if (Settled(pending.Attempt))
                continue;
            if (pending.Donor == move.Donor || pending.Recipient == move.Donor ||
                pending.Donor == move.Recipient || pending.Recipient == move.Recipient)
                return false;
        }

        _moves.Add(move.Attempt, move);
        _revisions[move.Donor] = move.DonorRevision + 1;
        _revisions[move.Recipient] = move.RecipientRevision + 1;
        return _facts.Add((move.Attempt, RangeGrantStep.Reserve));
    }

    private bool Has(Guid attempt, RangeGrantStep step) => _facts.Contains((attempt, step));

    private bool Settled(Guid attempt) =>
        Has(attempt, RangeGrantStep.Credit) || Has(attempt, RangeGrantStep.Refund) ||
        (Has(attempt, RangeGrantStep.Abort) && !Has(attempt, RangeGrantStep.Debit));

    private void Settle(RangeGrantMove move, Guid group)
    {
        Transit -= move.Units;
        _grants[group] = Balance(group) + move.Units;
        if (move.Key != null)
            _owners.Add(move.Key, group);
    }
}

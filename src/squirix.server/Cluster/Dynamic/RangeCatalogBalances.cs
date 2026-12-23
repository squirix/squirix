using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Cluster.Dynamic;

internal static class RangeCatalogBalances
{
    internal static void ValidateSuccessor(
        ImmutableArray<RangeCatalogCapacity> before, ImmutableArray<RangeCatalogCapacity> after, ulong previous)
    {
        var scopes = new Dictionary<string, RangeCatalogCapacity>(StringComparer.Ordinal);
        foreach (var scope in after)
            scopes.Add(scope.Namespace, scope);

        foreach (var scope in before)
        {
            if (!scopes.TryGetValue(scope.Namespace, out var next) || next.Limit != scope.Limit)
                throw new InvalidDataException("A configured capacity was lost or changed.");

            ValidateScope(scope, next, previous);
        }
    }

    private static void ValidateScope(RangeCatalogCapacity before, RangeCatalogCapacity after, ulong previous)
    {
        // Local writes can change the used/available split. Only an exact transfer may
        // change their sum. Check the net movement even across skipped checkpoints.
        var delta = new Dictionary<Guid, Int128>();
        foreach (var grant in before.Grants)
            delta[grant.Group] = (Int128)grant.Available + grant.Used;

        var pending = new Dictionary<Guid, RangeCatalogReservation>();
        foreach (var reservation in before.Reservations)
            pending.Add(reservation.Operation, reservation);

        var completed = new HashSet<RangeCatalogTerminal>(before.Terminals);
        foreach (var reservation in after.Reservations)
            AccountDebit(in reservation, pending, delta);

        foreach (var terminal in after.Terminals)
        {
            if (completed.Remove(terminal))
                continue;

            if (terminal.Revision <= previous)
                throw new InvalidDataException("A grant terminal was backdated.");

            var item = terminal.Reservation;
            AccountDebit(in item, pending, delta);
            var recipient = terminal.Refunded ? item.Source : item.Target;
            delta[recipient] = delta.GetValueOrDefault(recipient) + item.Amount;
        }

        if (pending.Count != 0 || completed.Count != 0)
            throw new InvalidDataException("A reservation or terminal proof was discarded.");

        ValidateDelta(after, delta);
    }

    private static void ValidateDelta(RangeCatalogCapacity after, Dictionary<Guid, Int128> delta)
    {
        foreach (var grant in after.Grants)
            delta[grant.Group] = delta.GetValueOrDefault(grant.Group) - grant.Available - grant.Used;

        foreach (var remaining in delta.Values)
        {
            if (remaining != 0)
                throw new InvalidDataException("Grant movement does not match the durable transfer proofs.");
        }
    }

    private static void AccountDebit(
        in RangeCatalogReservation item, Dictionary<Guid, RangeCatalogReservation> pending, Dictionary<Guid, Int128> delta)
    {
        if (!pending.Remove(item.Operation, out var original))
            delta[item.Source] = delta.GetValueOrDefault(item.Source) - item.Amount;
        else if (item != original)
            throw new InvalidDataException("An in-flight grant changed identity.");
    }
}

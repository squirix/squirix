using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>Exact logical membership for replay without consulting a newer physical cache.</summary>
internal static class RangeChargedKeys
{
    internal static IComparer<string> Order { get; } = Comparer<string>.Create(static (left, right) =>
    {
        var order = RangePartitioner.Hash(left).CompareTo(RangePartitioner.Hash(right));
        return order == 0 ? string.CompareOrdinal(left, right) : order;
    });

    internal static void Write(ref WireWriter writer, RangeGrantState[] grants)
    {
        foreach (var grant in grants)
        {
            writer.ItemCount(grant.Keys.Count, GroupSnapshotStore.DefaultMaxSnapshotBytes);
            foreach (var key in grant.Keys)
                writer.Text(key);
        }
    }

    internal static void Read(ref WireReader reader, RangeGrantState[] grants)
    {
        for (var i = 0; i < grants.Length; i++)
        {
            var count = reader.ItemCount(GroupSnapshotStore.DefaultMaxSnapshotBytes);
            if (count > grants[i].Capacity || count > reader.Remaining)
                throw new InvalidDataException("Invalid range occupancy length.");

            var keys = ImmutableSortedSet.CreateBuilder(Order);
            string? last = null;
            for (var j = 0; j < count; j++)
            {
                var key = reader.Text();
                if (string.IsNullOrWhiteSpace(key) || key.Length > 1024 || (last != null && Order.Compare(key, last) <= 0))
                    throw new InvalidDataException("Invalid or duplicate range occupancy key.");
                _ = keys.Add(key);
                last = key;
            }

            grants[i] = grants[i] with { Keys = keys.ToImmutable() };
        }
    }
}

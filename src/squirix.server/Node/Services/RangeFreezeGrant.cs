using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Node.Services;

/// <summary>Immutable namespace policy and occupied debit for a single frozen batch.</summary>
/// <param name="Cache">Canonical cache name.</param>
/// <param name="Configuration">Source membership configuration.</param>
/// <param name="Capacity">Cache capacity at the freeze.</param>
/// <param name="Units">Units charged to the frozen interval.</param>
internal readonly record struct RangeFreezeGrant(string Cache, ulong Configuration, int Capacity, int Units)
{
    private const byte Marker = 0xD1;

    internal static RangeFreezeGrant Project(RangeGrantState grant, RangeTransferRecord freeze) =>
        new(grant.Cache, grant.Configuration, grant.Capacity, RangeOccupiedCharges.Debit(grant, freeze));

    internal static byte[] Pack(RangeGrantState[] grants, RangeTransferRecord freeze, HashSet<string> namespaces)
    {
        var selected = new SortedDictionary<string, RangeFreezeGrant>(StringComparer.Ordinal);
        foreach (var grant in grants)
        {
            if (namespaces.Contains(grant.Cache) && !selected.TryAdd(grant.Cache, Project(grant, freeze)))
                throw Invalid();
        }

        if (selected.Count != namespaces.Count)
            throw Invalid();

        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(Marker);
        WriteGuid(ref writer, freeze.Identity.Attempt);
        WritePosition(ref writer, freeze.Position);
        writer.ItemCount(selected.Count, ReplicaTransferOptions.MessageBudgetBytes / 5);
        foreach (var grant in selected.Values)
        {
            grant.Validate();
            writer.Text(grant.Cache);
            writer.Unsigned(grant.Configuration);
            writer.Unsigned(ulong.CreateChecked(grant.Capacity));
            writer.Unsigned(ulong.CreateChecked(grant.Units));
            if (writer.Written > ReplicaTransferOptions.MessageBudgetBytes)
                throw new RangeExportLimitException();
        }

        return [.. buffer.WrittenSpan];
    }

    internal static RangeFreezeGrant[] Unpack(byte[] bytes, RangeTransferRecord freeze, HashSet<string> namespaces)
    {
        try
        {
            var reader = new WireReader(bytes);
            if (reader.Byte() != Marker || ReadGuid(ref reader) != freeze.Identity.Attempt ||
                ReadPosition(ref reader) != freeze.Position || reader.ItemCount(reader.Remaining / 5) != namespaces.Count)
                throw Invalid();

            var grants = new RangeFreezeGrant[namespaces.Count];
            for (var i = 0; i < grants.Length; i++)
            {
                var grant = new RangeFreezeGrant(
                    reader.Text(),
                    reader.Unsigned(),
                    int.CreateChecked(reader.Unsigned()),
                    int.CreateChecked(reader.Unsigned()));
                grant.Validate();
                if (!namespaces.Contains(grant.Cache) || (i > 0 && string.CompareOrdinal(grants[i - 1].Cache, grant.Cache) >= 0))
                    throw Invalid();
                grants[i] = grant;
            }

            return reader.Remaining != 0
                ? throw Invalid()
                : grants;
        }
        catch (Exception error) when (error is ArgumentException or OverflowException)
        {
            throw new InvalidDataException("Malformed frozen namespace proof.", error);
        }
    }

    private static InvalidDataException Invalid() => new("Invalid frozen namespace proof.");

    private void Validate()
    {
        if (string.IsNullOrWhiteSpace(Cache) || Configuration == 0 || Units < 0 || Units > Capacity)
            throw Invalid();
    }
}

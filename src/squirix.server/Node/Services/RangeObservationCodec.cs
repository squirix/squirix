using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Node.Services;

/// <summary>Transports elapsed durations, never timestamps from a different monotonic clock.</summary>
internal static class RangeObservationCodec
{
    internal static ReadOnlyMemory<byte> Pack(RangeObservation sample, TimeProvider clock)
    {
        var demand = sample.Demand;
        var host = sample.Resources;
        if (!demand.Complete || !demand.Policy.Valid || !host.Complete || demand.Sequence <= 0 ||
            demand.Ended <= demand.Started || demand.Rows.Length > demand.Policy.MaximumRanges)
            throw Invalid();

        var now = clock.GetTimestamp();
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.UInt32(uint.CreateChecked(demand.Policy.Version));
        writer.Unsigned(demand.Policy.Revision);
        writer.UInt32(uint.CreateChecked(demand.Policy.MaximumRanges));
        Write(ref writer, demand.Sequence);
        Write(ref writer, clock.GetElapsedTime(demand.Started, demand.Ended).Ticks);
        Write(ref writer, Age(clock, demand.Ended, now));
        WriteHost(ref writer, host);
        writer.ItemCount(demand.Rows.Length, RangeSamplingPolicy.MaximumCardinality);
        foreach (var row in demand.Rows)
        {
            WriteRow(ref writer, row);
            if (writer.Written > RangeObservationFrame.MaximumPayload)
                throw Invalid();
        }

        writer.Boolean(sample.Storage != null);
        if (sample.Storage != null)
        {
            writer.ItemCount(sample.Storage.Length, RangeSamplingPolicy.MaximumCardinality);
            foreach (var item in sample.Storage)
            {
                WriteGuid(ref writer, item.Group);
                WriteGuid(ref writer, item.Range);
                Write(ref writer, item.Entries);
                Write(ref writer, item.ResidentBytes);
                Write(ref writer, item.BackedBytes);
                Write(ref writer, item.MembershipChanges);
                Write(ref writer, Age(clock, item.Started, now));
            }
        }

        return writer.Written <= RangeObservationFrame.MaximumPayload ? buffer.WrittenMemory : throw Invalid();
    }

    internal static RangeObservation Unpack(RangeObservationFrame frame, string node, TimeProvider clock, long sent)
    {
        var now = clock.GetTimestamp();
        var rtt = Age(clock, sent, now);
        if (frame.Payload.Length > RangeObservationFrame.MaximumPayload)
            throw Invalid();
        var reader = new WireReader(frame.Payload.Span);
        var policy = new RangeSamplingPolicy(int.CreateChecked(reader.UInt32()), reader.Unsigned(), int.CreateChecked(reader.UInt32()));
        var sequence = Read(ref reader);
        var duration = Read(ref reader);
        var ended = LocalTime(clock, now, Read(ref reader), rtt);
        if (!policy.Valid || sequence <= 0 || !Window(duration))
            throw Invalid();

        var started = checked(ended - Scale(clock, duration));
        var host = ReadHost(ref reader);
        var rows = new RangeDemand[reader.ItemCount(policy.MaximumRanges)];
        for (var i = 0; i < rows.Length; i++)
            rows[i] = ReadRow(ref reader);

        RangeStorageEstimate[]? storage = null;
        if (reader.Boolean())
        {
            storage = new RangeStorageEstimate[reader.ItemCount(policy.MaximumRanges)];
            for (var i = 0; i < storage.Length; i++)
            {
                storage[i] = new RangeStorageEstimate(ReadGuid(ref reader), ReadGuid(ref reader), Read(ref reader), Read(ref reader), Read(ref reader))
                {
                    MembershipChanges = Read(ref reader),
                    Started = LocalTime(clock, now, Read(ref reader), rtt),
                };
            }
        }

        return reader.Remaining != 0
            ? throw Invalid()
            : new RangeObservation(
                node,
                frame.Scope.Cluster,
                frame.Scope.Revision,
                frame.Scope.MapRevision,
                new RangeDemandWindow(policy, sequence, started, ended, true, rows),
                host)
            { Storage = storage };
    }

    private static void WriteHost(ref WireWriter writer, RangeHostResources host)
    {
        Write(ref writer, host.WindowTicks);
        Write(ref writer, host.CpuTicks);
        Write(ref writer, host.ResidentBytes);
        Write(ref writer, host.BackedBytes);
        Write(ref writer, host.NetworkBytes);
        Write(ref writer, host.DiskBytes);
        Write(ref writer, host.FlushTicks);
        Write(ref writer, host.TransferBytes);
        Write(ref writer, host.CatalogNetworkBytes);
        Write(ref writer, host.CatalogDiskBytes);
        Write(ref writer, host.CatalogFlushTicks);
        writer.ItemCount(host.Groups.Length, RangeResourceWindow.MaxGroups);
        foreach (var group in host.Groups)
        {
            if (!group.Complete || string.IsNullOrEmpty(group.LeaderId) || group.LeaderId.Length > 128)
                throw Invalid();
            WriteGuid(ref writer, group.GroupId);
            writer.Text(group.LeaderId);
            writer.Unsigned(group.Term);
            Write(ref writer, group.LagEntries);
            Write(ref writer, group.LagTicks);
            Write(ref writer, group.FlushTicks);
            Write(ref writer, group.NetworkBytes);
            Write(ref writer, group.DiskBytes);
            Write(ref writer, group.TransferBytes);
        }
    }

    private static RangeHostResources ReadHost(ref WireReader reader)
    {
        var host = new RangeHostResources(
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            [],
            true)
        {
            TransferBytes = Read(ref reader),
            CatalogNetworkBytes = Read(ref reader),
            CatalogDiskBytes = Read(ref reader),
            CatalogFlushTicks = Read(ref reader),
        };
        if (!Window(host.WindowTicks))
            throw Invalid();
        var groups = new RangeGroupResources[reader.ItemCount(RangeResourceWindow.MaxGroups)];
        for (var i = 0; i < groups.Length; i++)
        {
            var group = ReadGuid(ref reader);
            var length = reader.Count();
            if (length is 0 or > 512)
                throw Invalid();
            var name = reader.ReadBytes(length, out _);
            groups[i] = new RangeGroupResources(
                group,
                WireReader.Utf8.GetString(name.Span),
                reader.Unsigned(),
                Read(ref reader),
                Read(ref reader),
                Read(ref reader),
                Read(ref reader),
                Read(ref reader),
                true)
            { TransferBytes = Read(ref reader) };
        }

        return host with { Groups = groups };
    }

    private static void WriteRow(ref WireWriter writer, RangeDemand row)
    {
        WriteGuid(ref writer, row.Group);
        WriteGuid(ref writer, row.Range);
        Write(ref writer, row.Reads);
        Write(ref writer, row.Writes);
        Write(ref writer, row.ClientBytes);
        Write(ref writer, row.QueueTicks);
        Write(ref writer, row.Refusals);
        Write(ref writer, row.Failures);
        Write(ref writer, row.Ambiguous);
        Write(ref writer, row.LocalGrantExhaustions);
        Write(ref writer, row.CapacityExhaustions);
        Write(ref writer, row.ReplicaWrites);
        Write(ref writer, row.ReplicaBytes);
        Write(ref writer, row.Expirations);
        Write(ref writer, row.Evictions);
        Write(ref writer, row.TransferBytes);
        Write(ref writer, row.ServiceTicks);
        Write(ref writer, row.ApplyTicks);
        Write(ref writer, row.TransferTicks);
        writer.ItemCount(row.Histogram.Length, 256);
        foreach (var count in row.Histogram)
            Write(ref writer, count);
        writer.ItemCount(row.Keys.Length, 64);
        foreach (var key in row.Keys)
        {
            writer.Unsigned(key.Hash);
            Write(ref writer, key.Count);
            Write(ref writer, key.Error);
        }

        writer.ItemCount(row.Bins.Length, 256);
        foreach (var bin in row.Bins)
        {
            writer.Unsigned(bin.Hash);
            writer.Unsigned(bin.Last);
            Write(ref writer, bin.Reads);
            Write(ref writer, bin.Writes);
            Write(ref writer, bin.Bytes);
            Write(ref writer, bin.PeakBytes);
        }
    }

    private static RangeDemand ReadRow(ref WireReader reader)
    {
        var row = new RangeDemand(
            ReadGuid(ref reader),
            ReadGuid(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            Read(ref reader),
            [],
            [])
        {
            ServiceTicks = Read(ref reader),
            ApplyTicks = Read(ref reader),
            TransferTicks = Read(ref reader),
        };
        var histogram = new long[reader.ItemCount(256)];
        for (var i = 0; i < histogram.Length; i++)
            histogram[i] = Read(ref reader);
        var keys = new RangeDemandKey[reader.ItemCount(64)];
        for (var i = 0; i < keys.Length; i++)
            keys[i] = new RangeDemandKey(reader.Unsigned(), Read(ref reader), Read(ref reader));
        var bins = new RangeLoadBin[reader.ItemCount(256)];
        for (var i = 0; i < bins.Length; i++)
            bins[i] = new RangeLoadBin(reader.Unsigned(), reader.Unsigned(), Read(ref reader), Read(ref reader), Read(ref reader), Read(ref reader));
        return row with { Histogram = histogram, Keys = keys, Bins = bins };
    }

    private static long Age(TimeProvider clock, long when, long now)
    {
        if (when > now)
            throw Invalid();
        var ticks = clock.GetElapsedTime(when, now).Ticks;
        return ticks >= 0 && ticks <= RangeSamplingPolicy.MaximumAge.Ticks ? ticks : throw Invalid();
    }

    private static long LocalTime(TimeProvider clock, long now, long age, long rtt) =>
        age > RangeSamplingPolicy.MaximumAge.Ticks - rtt ? throw Invalid() : checked(now - Scale(clock, age + rtt));

    private static long Scale(TimeProvider clock, long ticks) =>
        checked((long)((((Int128)ticks * clock.TimestampFrequency) + TimeSpan.TicksPerSecond - 1) / TimeSpan.TicksPerSecond));

    private static bool Window(long ticks) => ticks >= RangeSamplingPolicy.Duration.Ticks && ticks < RangeSamplingPolicy.MaximumAge.Ticks;

    private static long Read(ref WireReader reader) => long.CreateChecked(reader.Unsigned());

    private static void Write(ref WireWriter writer, long value) => writer.Unsigned(ulong.CreateChecked(value));

    private static InvalidDataException Invalid() => new("Invalid or stale placement observation.");
}

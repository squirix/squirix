using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.RegisterTestKit;

/// <summary>Checks one independent Knossos register per key, with zero as its initial value.</summary>
internal static class RegisterLinearizability
{
    internal static async Task<List<string>> CheckAsync(IReadOnlyList<RegisterWrite> writes, IReadOnlyList<RegisterRead> reads, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // Writer identities, unique values and sequential writes are constraints of the workload.
        // Send all successful reads to Knossos, including observations already known to be stale.
        var violations = ValidateWriters(writes);
        if (violations.Count != 0)
            return violations;

        foreach (var (key, events) in GroupByKey(writes, reads))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!await Knossos.CheckAsync(Encode(events), cancellationToken).ConfigureAwait(false))
                violations.Add($"key {key}: no linearization exists for the complete history");
        }

        cancellationToken.ThrowIfCancellationRequested();
        return violations;
    }

    internal static List<string> ValidateWriters(IReadOnlyList<RegisterWrite> writes)
    {
        var byKey = new SortedDictionary<string, List<RegisterWrite>>(StringComparer.Ordinal);
        foreach (var write in writes)
        {
            if (!byKey.TryGetValue(write.Key, out var list))
            {
                list = [];
                byKey.Add(write.Key, list);
            }

            list.Add(write);
        }

        var violations = new List<string>();
        foreach (var (key, calls) in byKey)
            CheckWriters(key, calls, violations);
        return violations;
    }

    private static void CheckWriters(string key, List<RegisterWrite> writes, List<string> violations)
    {
        writes.Sort(static (a, b) => a.Start.CompareTo(b.Start));
        var anonymous = writes[0].Stamp.Client == Guid.Empty;
        var previous = new Dictionary<Guid, RegisterWrite>();
        var values = new HashSet<long>();
        foreach (ref readonly var write in CollectionsMarshal.AsSpan(writes))
        {
            var writer = write.Stamp.Client;
            if (!values.Add(write.Value) || (writer == Guid.Empty) != anonymous)
            {
                violations.Add($"key {key}: missing writer identity or repeated register value");
                return;
            }

            if (write.Value <= 0 || write.End < write.Start ||
                (previous.TryGetValue(writer, out var last) && (write.Value <= last.Value || write.Start < last.End)))
            {
                violations.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"key {key}: write of {write.Value} at [{write.Start}, {write.End}] breaks the single writer contract: positive values, increasing, one call at a time"));
                return;
            }

            previous[writer] = write;
        }
    }

    private static SortedDictionary<string, List<Event>> GroupByKey(IReadOnlyList<RegisterWrite> writes, IReadOnlyList<RegisterRead> reads)
    {
        var keys = new SortedDictionary<string, List<Event>>(StringComparer.Ordinal);
        var observed = new HashSet<(string Key, long Value)>();
        foreach (var read in reads)
        {
            if (read.End < read.Start)
                throw new ArgumentException("A read ends before it starts.", nameof(reads));
            Add(read.Key, read.Start, read.End, read.Observed, true, true);
            _ = observed.Add((read.Key, read.Observed));
        }

        foreach (var write in writes)
        {
            // A timeout may take effect arbitrarily late. Invisible writes can always be omitted.
            if (write.Acked || observed.Contains((write.Key, write.Value)))
                Add(write.Key, write.Start, write.End, write.Value, false, write.Acked);
        }

        return keys;

        void Add(string key, long start, long end, long value, bool read, bool acknowledged)
        {
            if (!keys.TryGetValue(key, out var events))
            {
                events = [];
                keys.Add(key, events);
            }

            // Distinct processes let an indeterminate call stay pending across later invocations.
            var process = events.Count / 2;
            var operation = read ? "read" : "write";
            events.Add(new Event(start, false, process, operation, "invoke", read ? null : value));
            events.Add(new Event(end, true, process, operation, acknowledged ? "ok" : "info", value));
        }
    }

    private static string Encode(List<Event> events)
    {
        // Only a strictly earlier completion forces precedence. Observer positions never tie.
        events.Sort(static (x, y) => (x.Time, x.Response, x.Process).CompareTo((y.Time, y.Response, y.Process)));
        var buffer = new StringBuilder("{:initial 0 :events [");
        foreach (ref readonly var item in CollectionsMarshal.AsSpan(events))
        {
            var value = item.Value?.ToString(CultureInfo.InvariantCulture) ?? "nil";
            _ = buffer.Append(CultureInfo.InvariantCulture, $"{{:process {item.Process} :time {item.Time} :type :{item.Type} :f :{item.Function} :value {value}}}");
        }

        return buffer.Append("]}").ToString();
    }

    private readonly record struct Event(long Time, bool Response, int Process, string Function, string Type, long? Value);
}

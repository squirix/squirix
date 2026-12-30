using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Node.App.Decorators;

namespace Squirix.Server.Node.Observability.Metrics;

/// <summary>Scrapes <see cref="System.Diagnostics.Metrics" /> instruments from the <c language="csharp">Squirix</c> meter.</summary>
[Immutable]
internal sealed class PrometheusMetricsScraper : IDisposable
{
    private const int ExpectedLineLength = 64;
    private readonly Lock _creationLock = new();
    private readonly MeterListener _listener;
    private readonly ConcurrentDictionary<string, MetricSeries> _metrics = new(StringComparer.Ordinal);
    private readonly List<MetricSeries> _metricsInOrder = [];

    internal PrometheusMetricsScraper(Meter? meter)
    {
        _listener = CreateListener(meter);
        if (meter != null)
            _listener.Start();
    }

    internal Action<StringBuilder>? AppendRanges { get; init; }

    public void Dispose() => _listener.Dispose();

    internal static PrometheusMetricsScraper CreateIsolated() => new(null);

    /// <summary>Records one measurement into the series identified by the metric name and the public label set.</summary>
    /// <param name="metric">The instrument name.</param>
    /// <param name="isObservable">Whether the instrument is observable (its value replaces the sum instead of adding to it).</param>
    /// <param name="tags">Full instrument tags.</param>
    /// <param name="value">The measured value.</param>
    internal void RecordMeasurement(string metric, bool isObservable, ReadOnlySpan<KeyValuePair<string, object?>> tags, double value)
    {
        _ = _metrics.TryGetValue(metric, out var series);
        if (series?.SuccessfulCacheOperations is { } cache)
        {
            var slot = GetSuccessfulCacheOperationSlot(tags);
            if (slot >= 0)
            {
                var existing = Volatile.Read(ref cache[slot]);
                if (existing != null)
                    existing.Record(value, isObservable);
                else
                    Volatile.Write(ref cache[slot], RecordWithPublicLabels(metric, series, isObservable, tags, value));

                return;
            }
        }

        _ = RecordWithPublicLabels(metric, series, isObservable, tags, value);
    }

    internal string Scrape(bool includeNodeMetrics = false)
    {
        _listener.RecordObservableInstruments();
        var exported = SnapshotForExport();
        var sb = new StringBuilder(exported.Count * 2 * ExpectedLineLength);
        var emitted = new HashSet<(string Name, string Labels)>();
        AppendExportedMetrics(sb, emitted, exported, true);
        AppendExportedMetrics(sb, emitted, exported, false);
        if (includeNodeMetrics)
        {
            NodeProcessMetrics.Append(sb);
            AppendRanges?.Invoke(sb);
            if (_metrics.TryGetValue(CacheMetrics.OperationDurationName, out var durations))
            {
                foreach (var series in durations.CopySeries(_creationLock))
                    series.AppendBuckets(sb);
            }
        }

        return sb.ToString();
    }

    private static void AppendExportedMetrics(
        StringBuilder sb,
        HashSet<(string Name, string Labels)> emitted,
        List<(MetricSeries Metric, string Labels, double Sum, double Last)> exported,
        bool useSum)
    {
        foreach (var (metric, labels, sum, last) in CollectionsMarshal.AsSpan(exported))
        {
            var name = useSum ? metric.ExportName : metric.LastExportName;
            if (!emitted.Add((name, labels)))
                continue;

            _ = sb.Append(name);
            if (labels.Length > 0)
                _ = sb.Append('{').Append(labels).Append('}');

            _ = sb.Append(' ');
            AppendNumber(sb, useSum ? sum : last);
            _ = sb.Append('\n');
        }
    }

    private static void AppendNumber(StringBuilder destination, double value)
    {
        if (double.IsNaN(value))
            _ = destination.Append("NaN");
        else if (double.IsPositiveInfinity(value))
            _ = destination.Append("+Inf");
        else if (double.IsNegativeInfinity(value))
            _ = destination.Append("-Inf");
        else
            _ = destination.Append(CultureInfo.InvariantCulture, $"{value}");
    }

    private static int GetSuccessfulCacheOperationSlot(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        // CacheMetrics supplies these constant keys and values. All other tags use the general label policy.
        if (tags.Length != 3 || !ReferenceEquals(tags[0].Key, "cache") || !ReferenceEquals(tags[1].Key, "operation") || !ReferenceEquals(tags[2].Key, "result") ||
            !ReferenceEquals(tags[2].Value, CacheOperationResults.Ok))
            return -1;

        var operation = tags[1].Value;
        return operation switch
        {
            _ when ReferenceEquals(operation, CacheOperationNames.Get) => 0,
            _ when ReferenceEquals(operation, CacheOperationNames.Set) => 1,
            _ => -1,
        };
    }

    private MeterListener CreateListener(Meter? meter)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, meter))
                    listener.EnableMeasurementEvents(instrument);
            },
        };

        listener.SetMeasurementEventCallback<long>((inst, m, tags, _) => RecordMeasurement(inst.Name, inst.IsObservable, tags, m));
        listener.SetMeasurementEventCallback<int>((inst, m, tags, _) => RecordMeasurement(inst.Name, inst.IsObservable, tags, m));
        listener.SetMeasurementEventCallback<double>((inst, m, tags, _) => RecordMeasurement(inst.Name, inst.IsObservable, tags, m));
        return listener;
    }

    private MetricSeries GetOrAddMetric(string metric)
    {
        lock (_creationLock)
        {
            if (_metrics.TryGetValue(metric, out var series))
                return series;

            series = new MetricSeries(metric);
            _metricsInOrder.Add(series);
            _metrics[metric] = series;
            return series;
        }
    }

    private Series RecordWithPublicLabels(string metric, MetricSeries? series, bool isObservable, ReadOnlySpan<KeyValuePair<string, object?>> tags, double value)
    {
        var labels = PrometheusScrapeLabelPolicy.LabelBuffer.Rent();
        try
        {
            PrometheusScrapeLabelPolicy.BuildPublicLabelKey(tags, labels);
            var key = labels.AsSpan();

            series ??= GetOrAddMetric(metric);
            if (!series.ByLabels.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(key, out var existing))
                return series.AddOrRecord(key, value, isObservable, _creationLock);

            existing.Record(value, isObservable);
            return existing;
        }
        finally
        {
            PrometheusScrapeLabelPolicy.LabelBuffer.Return(labels);
        }
    }

    /// <summary>
    /// Copies every series in creation order. Sum and last are read separately without a lock, so a series seen
    /// mid-update may pair a sum and a last value from adjacent moments; each is a value that was actually recorded.
    /// </summary>
    /// <returns>The series values at the time of the call.</returns>
    private List<(MetricSeries Metric, string Labels, double Sum, double Last)> SnapshotForExport()
    {
        MetricSeries[] metrics;
        lock (_creationLock)
            metrics = [.. _metricsInOrder];

        var result = new List<(MetricSeries Metric, string Labels, double Sum, double Last)>();
        foreach (var metric in metrics)
            foreach (var series in metric.CopySeries(_creationLock))
                result.Add((metric, series.Labels, series.ReadSum(), series.ReadLast()));

        return result;
    }

    /// <summary>Label filtering for the public HTTP Prometheus scrape profile.</summary>
    private static class PrometheusScrapeLabelPolicy
    {
        private const int FormatScratchChars = 64;
        private const int MaxStackTags = 16;

        private static readonly FrozenSet<string> ExcludedLabelNames = new[] { "cache", "exception_type" }.ToFrozenSet(StringComparer.Ordinal);

        internal static void AppendSanitizedMetricName(StringBuilder sb, string name)
        {
            if (name.Length == 0)
                return;

            if (name[0] >= '0' && name[0] <= '9')
                _ = sb.Append('_');

            for (var i = 0; i < name.Length; i++)
            {
                var ch = name[i];
                if (ch is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or (>= '0' and <= '9') || ch == '_' || ch == ':')
                    _ = sb.Append(ch);
                else
                    _ = sb.Append('_');
            }
        }

        /// <summary>Writes the Prometheus label set of the public tags (sorted by key) into <paramref name="buffer" />.</summary>
        /// <param name="tags">Full instrument tags.</param>
        /// <param name="buffer">Receives the label set without outer braces.</param>
        internal static void BuildPublicLabelKey(ReadOnlySpan<KeyValuePair<string, object?>> tags, LabelBuffer buffer)
        {
            if (tags.Length == 0)
                return;

            Span<int> order = stackalloc int[MaxStackTags];
            var rented = tags.Length > MaxStackTags ? ArrayPool<LabelOrder>.Shared.Rent(tags.Length) : null;

            try
            {
                var count = rented == null ? SortSmallLabelSet(tags, order) : SortLargeLabelSet(tags, rented);

                Span<char> scratch = stackalloc char[FormatScratchChars];
                for (var i = 0; i < count; i++)
                {
                    if (i > 0)
                        buffer.Append(',');
                    var tag = tags[rented == null ? order[i] : rented[i].Index];
                    AppendSanitizedName(buffer, tag.Key);
                    buffer.Append("=\"");
                    AppendValue(buffer, tag.Value, scratch);
                    buffer.Append('"');
                }
            }
            finally
            {
                if (rented != null)
                    ArrayPool<LabelOrder>.Shared.Return(rented, true);
            }
        }

        private static void AppendEscaped(LabelBuffer buffer, ReadOnlySpan<char> s)
        {
            if (s.IndexOfAny('\\', '\n', '"') < 0)
            {
                buffer.Append(s);
                return;
            }

            foreach (var ch in s)
            {
                switch (ch)
                {
                    case '\\':
                        buffer.Append(@"\\");
                        break;
                    case '\n':
                        buffer.Append(@"\n");
                        break;
                    case '"':
                        buffer.Append(@"\""");
                        break;
                    default:
                        buffer.Append(ch);
                        break;
                }
            }
        }

        private static void AppendSanitizedName(LabelBuffer buffer, string name)
        {
            if (name.Length == 0)
                return;

            if (name[0] >= '0' && name[0] <= '9')
                buffer.Append('_');

            for (var i = 0; i < name.Length; i++)
            {
                var ch = name[i];
                buffer.Append(ch is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or (>= '0' and <= '9') || ch == '_' ? ch : '_');
            }
        }

        /// <summary>
        /// Appends the label value text exactly as <c language="csharp">Convert.ToString(value, InvariantCulture)</c>
        /// renders it, formatting common value types without allocating a string.
        /// </summary>
        /// <param name="buffer">The destination buffer.</param>
        /// <param name="value">The tag value.</param>
        /// <param name="scratch">Scratch space for span formatting.</param>
        private static void AppendValue(LabelBuffer buffer, object? value, scoped Span<char> scratch)
        {
            switch (value)
            {
                case null:
                    return;
                case string text:
                    AppendEscaped(buffer, text);
                    return;
                case bool flag:
                    buffer.Append(flag ? bool.TrueString : bool.FalseString);
                    return;
                case char ch:
                    AppendEscaped(buffer, new ReadOnlySpan<char>(in ch));
                    return;
                case ISpanFormattable formattable when formattable.TryFormat(scratch, out var written, default, CultureInfo.InvariantCulture):
                    AppendEscaped(buffer, scratch[..written]);
                    return;
                default:
                    AppendEscaped(buffer, Convert.ToString(value, CultureInfo.InvariantCulture));
                    return;
            }
        }

        private static int SortLargeLabelSet(ReadOnlySpan<KeyValuePair<string, object?>> tags, Span<LabelOrder> order)
        {
            var count = 0;
            for (var i = 0; i < tags.Length; i++)
            {
                var name = tags[i].Key;
                if (!ExcludedLabelNames.Contains(name))
                    order[count++] = new LabelOrder(name, i);
            }

            order[..count].Sort(static (left, right) =>
            {
                var byName = string.CompareOrdinal(left.Name, right.Name);
                return byName != 0 ? byName : left.Index.CompareTo(right.Index);
            });

            return count;
        }

        private static int SortSmallLabelSet(ReadOnlySpan<KeyValuePair<string, object?>> tags, Span<int> order)
        {
            var count = 0;
            for (var i = 0; i < tags.Length; i++)
            {
                if (ExcludedLabelNames.Contains(tags[i].Key))
                    continue;

                var j = count++;
                while (j > 0 && string.CompareOrdinal(tags[order[j - 1]].Key, tags[i].Key) > 0)
                {
                    order[j] = order[j - 1];
                    j--;
                }

                order[j] = i;
            }

            return count;
        }

        private readonly record struct LabelOrder(string Name, int Index);

        /// <summary>Append-only char buffer reused per thread so the record path does not allocate.</summary>
        internal sealed class LabelBuffer
        {
            private const int InitialCapacity = 512;
            private const int MaxRetainedCapacity = 8192;

            private static readonly ThreadLocal<LabelBuffer> Cache = new(static () => new LabelBuffer());

            private char[] _chars = new char[InitialCapacity];
            private int _length;

            private LabelBuffer()
            {
            }

            internal static LabelBuffer Rent()
            {
                var buffer = Cache.Value!;
                buffer._length = 0;
                return buffer;
            }

            internal static void Return(LabelBuffer buffer)
            {
                if (buffer._chars.Length > MaxRetainedCapacity)
                    buffer._chars = new char[InitialCapacity];
            }

            internal void Append(char ch)
            {
                if (_length == _chars.Length)
                    Grow(1);
                _chars[_length++] = ch;
            }

            internal void Append(ReadOnlySpan<char> text)
            {
                if (text.Length > _chars.Length - _length)
                    Grow(text.Length);
                text.CopyTo(_chars.AsSpan(_length));
                _length += text.Length;
            }

            internal ReadOnlySpan<char> AsSpan() => _chars.AsSpan(0, _length);

            private void Grow(int additional) => Array.Resize(ref _chars, Math.Max(_chars.Length * 2, _length + additional));
        }
    }

    [Immutable]
    private sealed class MetricSeries
    {
        private readonly List<Series> _inOrder = [];

        internal MetricSeries(string name)
        {
            var normalized = new StringBuilder(name.Length);
            PrometheusScrapeLabelPolicy.AppendSanitizedMetricName(normalized, name);
            ExportName = normalized.ToString();
            LastExportName = ExportName + "_last";
            if (string.Equals(name, CacheMetrics.OperationDurationName, StringComparison.Ordinal) ||
                string.Equals(name, CacheMetrics.OperationsTotalName, StringComparison.Ordinal))
                SuccessfulCacheOperations = new Series?[2];
        }

        internal ConcurrentDictionary<string, Series> ByLabels { get; } = new(StringComparer.Ordinal);

        internal string ExportName { get; }

        internal string LastExportName { get; }

        /// <summary>Gets the canonical series references for successful Get and Set operations.</summary>
        internal Series?[]? SuccessfulCacheOperations { get; }

        internal Series AddOrRecord(ReadOnlySpan<char> labels, double value, bool isObservable, Lock creationLock)
        {
            lock (creationLock)
            {
                if (ByLabels.GetAlternateLookup<ReadOnlySpan<char>>().TryGetValue(labels, out var existing))
                {
                    existing.Record(value, isObservable);
                    return existing;
                }

                var key = labels.ToString();
                var series = new Series(key, value, string.Equals(ExportName, CacheMetrics.OperationDurationName, StringComparison.Ordinal));
                _inOrder.Add(series);
                ByLabels[key] = series;
                return series;
            }
        }

        internal Series[] CopySeries(Lock creationLock)
        {
            lock (creationLock)
                return [.. _inOrder];
        }
    }

    /// <summary>Sum and last value of one label set; both are updated lock-free.</summary>
    private sealed class Series
    {
        private static readonly double[] Bounds = [0.00001, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];
        private readonly long[]? _buckets;
        private long _lastBits;
        private long _sumBits;

        internal Series(string labels, double value, bool histogram)
        {
            Labels = labels;
            if (histogram)
            {
                _buckets = new long[Bounds.Length + 1];
                ObserveDuration(value);
            }

            _sumBits = BitConverter.DoubleToInt64Bits(0d + value);
            _lastBits = BitConverter.DoubleToInt64Bits(value);
        }

        internal string Labels { get; }

        internal void AppendBuckets(StringBuilder output)
        {
            if (_buckets == null)
                return;

            long count = 0;
            for (var i = 0; i < _buckets.Length; i++)
            {
                count += Volatile.Read(ref _buckets[i]);
                _ = output.Append(CacheMetrics.OperationDurationName).Append("_bucket{");
                if (Labels.Length > 0)
                    _ = output.Append(Labels).Append(',');
                _ = output.Append("le=\"");
                if (i == Bounds.Length)
                    _ = output.Append("+Inf");
                else
                    AppendNumber(output, Bounds[i]);

                _ = output.Append("\"} ").Append(CultureInfo.InvariantCulture, $"{count}").Append('\n');
            }
        }

        internal double ReadLast() => BitConverter.Int64BitsToDouble(Volatile.Read(ref _lastBits));

        internal double ReadSum() => BitConverter.Int64BitsToDouble(Volatile.Read(ref _sumBits));

        internal void Record(double value, bool isObservable)
        {
            if (_buckets != null)
                ObserveDuration(value);

            if (isObservable)
            {
                Volatile.Write(ref _sumBits, BitConverter.DoubleToInt64Bits(value));
            }
            else
            {
                var current = Volatile.Read(ref _sumBits);
                while (true)
                {
                    var updated = BitConverter.DoubleToInt64Bits(BitConverter.Int64BitsToDouble(current) + value);
                    var observed = Interlocked.CompareExchange(ref _sumBits, updated, current);
                    if (observed == current)
                        break;

                    current = observed;
                }
            }

            Volatile.Write(ref _lastBits, BitConverter.DoubleToInt64Bits(value));
        }

        private void ObserveDuration(double value)
        {
            // Increment one bin per operation. Prefix sums at scrape time keep buckets monotonic during writes.
            var index = Array.BinarySearch(Bounds, value);
            _ = Interlocked.Increment(ref _buckets![index < 0 ? ~index : index]);
        }
    }
}

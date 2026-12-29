using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Threading;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Networking.Scurry;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>One bounded history per node lifetime. Only a failed election formats the samples.</summary>
internal sealed class PeerExchangeHistory
{
    private readonly long _origin = Stopwatch.GetTimestamp();
    private readonly Queue<PeerExchangeTiming> _recent = new();
    private int _dropped;

    internal string Describe()
    {
        PeerExchangeTiming[] samples;
        int dropped;
        lock (_recent)
        {
            samples = [.. _recent];
            dropped = _dropped;
        }

        var buckets = new SortedDictionary<int, Bucket>();
        var failures = new Dictionary<string, PeerExchangeTiming>(StringComparer.Ordinal);
        foreach (var sample in samples)
        {
            var second = Convert.ToInt32(Math.Floor(Stopwatch.GetElapsedTime(_origin, sample.Started).TotalSeconds));
            if (!buckets.TryGetValue(second, out var bucket))
            {
                bucket = new Bucket();
                buckets.Add(second, bucket);
            }

            bucket.Add(sample);
            if (sample is { Replied: false, Operation: PeerOperation.PreVote or PeerOperation.RequestVote })
                failures[sample.Peer] = sample;
        }

        var result = new StringBuilder();
        _ = result.AppendLine(
            CultureInfo.InvariantCulture,
            $"Replication RPCs by start second since node startup (completed={samples.Length}, dropped={dropped}, threads={ThreadPool.ThreadCount}, queued={ThreadPool.PendingWorkItemCount})");
        _ = result.AppendLine("sec calls reuse dial tls ready replies cancelled failed(pool/dial/tls/write/read) maxMs(pool/dial/tls/write/read)");
        foreach (var (second, bucket) in buckets)
            _ = result.AppendLine(CultureInfo.InvariantCulture, $"{second} {bucket}");
        foreach (var (peer, sample) in failures)
        {
            var start = Stopwatch.GetElapsedTime(_origin, sample.Started);
            _ = result.AppendLine(
                CultureInfo.InvariantCulture,
                $"last failed {sample.Operation} to {peer} at {start} stage={Stage(sample)} cold={sample.Dial != 0} callerCancelled={sample.CallerCancelled} elapsed={Stopwatch.GetElapsedTime(sample.Started, sample.Finished)}");
        }

        return result.ToString();
    }

    internal void Record(PeerExchangeTiming sample)
    {
        lock (_recent)
        {
            if (_recent.Count == 4096)
            {
                _ = _recent.Dequeue();
                _dropped++;
            }

            _recent.Enqueue(sample);
        }
    }

    private static string Stage(PeerExchangeTiming sample) => sample switch
    {
        { Read: not 0 } => "read",
        { Write: not 0 } => "write",
        { Ready: not 0 } => "before-write",
        { Tls: not 0 } => "tls",
        { Dial: not 0 } => "dial",
        _ => "pool",
    };

    private sealed class Bucket
    {
        private readonly int[] _failed = new int[5];
        private readonly int[] _max = new int[5];
        private int _calls;
        private int _cancelled;
        private int _dial;
        private int _ready;
        private int _replies;
        private int _reuse;
        private int _tls;

        public override string ToString() => $"{_calls} {_reuse} {_dial} {_tls} {_ready} {_replies} {_cancelled} {Format(_failed)} {Format(_max)}";

        internal void Add(PeerExchangeTiming sample)
        {
            _calls++;
            if (sample.Dial != 0)
                _dial++;
            else if (sample.Ready != 0)
                _reuse++;
            if (sample.Tls != 0)
                _tls++;
            if (sample.Ready != 0)
                _ready++;
            if (sample.Replied)
                _replies++;
            else if (sample.CallerCancelled)
                _cancelled++;

            Track(0, sample.Started, sample.Dial != 0 ? sample.Dial : sample.Ready, sample.Finished);
            Track(1, sample.Dial, sample.Tls, sample.Finished);
            Track(2, sample.Tls, sample.Ready, sample.Finished);
            Track(3, sample.Write, sample.Read, sample.Finished);
            Track(4, sample.Read, sample.Replied ? sample.Finished : 0, sample.Finished);
        }

        private static string Format(int[] values) => $"{values[0]}/{values[1]}/{values[2]}/{values[3]}/{values[4]}";

        private void Track(int index, long start, long end, long finished)
        {
            if (start == 0)
                return;
            if (end == 0)
            {
                _failed[index]++;
                end = finished;
            }

            _max[index] = Math.Max(_max[index], Convert.ToInt32(Stopwatch.GetElapsedTime(start, end).TotalMilliseconds));
        }
    }
}

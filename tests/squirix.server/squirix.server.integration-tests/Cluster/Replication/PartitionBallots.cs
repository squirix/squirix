using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Retains the latest result and outstanding calls per directed voting link across a network heal.</summary>
internal sealed class PartitionBallots
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string Group, string Path), Link> _links = [];
    private long _heal;

    internal Action<string> Begin(string group, string path, CancellationToken token)
    {
        lock (_gate)
        {
            if (!_links.TryGetValue((group, path), out var link))
            {
                link = new Link();
                _links.Add((group, path), link);
            }

            var id = ++link.Started;
            var start = Stopwatch.GetTimestamp();
            link.Pending.Add(id, (start, token));
            return result =>
            {
                lock (_gate)
                {
                    _ = link.Pending.Remove(id);
                    link.Last = $"#{id} elapsed={Stopwatch.GetElapsedTime(start)} cancelled={token.IsCancellationRequested} {result}";
                    link.Finished = Stopwatch.GetTimestamp();
                }
            };
        }
    }

    internal string Describe(string dataGroup, string catalogGroup)
    {
        lock (_gate)
        {
            var lines = new List<string>
                { $"Peer RPCs since recovery ({Stopwatch.GetElapsedTime(_heal)}) threads={ThreadPool.ThreadCount} queued={ThreadPool.PendingWorkItemCount}" };
            foreach (var (key, link) in _links)
            {
                if (!string.Equals(key.Group, dataGroup, StringComparison.Ordinal) && !string.Equals(key.Group, catalogGroup, StringComparison.Ordinal))
                    continue;

                var last = link.Last == null ? "none" : $"at={Stopwatch.GetElapsedTime(_heal, link.Finished)} {link.Last}";
                lines.Add($"{key.Group} {key.Path} startedAfterRecovery={link.Started - link.AtHeal} last={last}");
                foreach (var (id, call) in link.Pending)
                    lines.Add($"  pending #{id} since={Stopwatch.GetElapsedTime(_heal, call.Start)} cancelled={call.Token.IsCancellationRequested}");
            }

            return string.Join(Environment.NewLine, lines);
        }
    }

    internal void MarkHeal()
    {
        lock (_gate)
        {
            _heal = Stopwatch.GetTimestamp();
            foreach (var link in _links.Values)
                link.AtHeal = link.Started;
        }
    }

    private sealed class Link
    {
        internal int AtHeal { get; set; }

        internal long Finished { get; set; }

        internal string? Last { get; set; }

        internal Dictionary<int, (long Start, CancellationToken Token)> Pending { get; } = [];

        internal int Started { get; set; }
    }
}

using System;
using System.Collections.Generic;
using System.Threading;

namespace Squirix.E2ETests.Cluster;

/// <summary>Reference model for the two preloaded members of a contested removal, with no intervening inserts.</summary>
internal sealed class AtomicRemoveHistory
{
    private readonly List<Observation> _events = [];
    private int _clock;

    internal enum Action
    {
        Remove,
        Unknown,
        Rejected,
        ReadFirst,
        ReadSecond,
    }

    internal readonly record struct Observation(int Start, int End, Action Kind, int Result);

    internal int Begin() => Interlocked.Increment(ref _clock);

    internal void End(int start, Action kind, int result)
    {
        var end = Begin();
        lock (_events)
        {
            _events.Add(new(start, end, kind, result));
        }
    }

    internal Observation[] Snapshot() => _events.ToArray();

    internal static int[]? Witness(Observation[] events)
    {
        var positions = new HashSet<int>();
        foreach (var item in events)
        {
            if (item.Start <= 0 || item.End <= item.Start || !positions.Add(item.Start) || !positions.Add(item.End))
            {
                return null;
            }
        }

        // Only overlapping calls may be reordered. Each successful removal changes both members together.
        var order = new int[events.Length];
        var used = new bool[events.Length];
        return Search(0, true) ? order : null;

        bool Search(int depth, bool present)
        {
            if (depth == events.Length)
            {
                return true;
            }

            var earliest = int.MaxValue;
            for (var i = 0; i < events.Length; i++)
            {
                if (!used[i])
                {
                    earliest = Math.Min(earliest, events[i].End);
                }
            }

            for (var i = 0; i < events.Length; i++)
            {
                var item = events[i];
                if (used[i] || item.Start > earliest)
                {
                    continue;
                }

                used[i] = true;
                order[depth] = item.Start;
                var legal = item.Kind switch
                {
                    Action.Remove => item.Result == (present ? 2 : 0) && Search(depth + 1, false),
                    Action.Unknown => Search(depth + 1, present) || (present && Search(depth + 1, false)),
                    Action.Rejected => Search(depth + 1, present),
                    Action.ReadFirst => item.Result == (present ? 1 : 0) && Search(depth + 1, present),
                    Action.ReadSecond => item.Result == (present ? 2 : 0) && Search(depth + 1, present),
                    _ => false,
                };
                used[i] = false;
                if (legal)
                {
                    return true;
                }
            }

            return false;
        }
    }
}

using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;

namespace Squirix.Server.TestKit;

/// <summary>Reference model for the two preloaded members of a contested removal, including replacement writes.</summary>
internal sealed class AtomicRemoveHistory
{
    private readonly List<Observation> _events = [];
    private int _clock;

    internal enum Action
    {
        /// <summary>Remove both members atomically.</summary>
        Remove = 0,

        /// <summary>Removal with an uncertain result.</summary>
        Unknown = 1,

        /// <summary>Operation refused without mutation.</summary>
        Rejected = 2,

        /// <summary>Restore the first member.</summary>
        RestoreFirst = 3,

        /// <summary>Restore the second member.</summary>
        RestoreSecond = 4,

        /// <summary>Read the first member.</summary>
        ReadFirst = 5,

        /// <summary>Read the second member.</summary>
        ReadSecond = 6,
    }

    internal static int[]? Witness(Observation[] events)
    {
        var positions = new HashSet<int>();
        foreach (var item in events)
        {
            if (item.Start <= 0 || item.End <= item.Start || !positions.Add(item.Start) || !positions.Add(item.End))
                return null;
        }

        // Only overlapping calls may be reordered. Each successful removal changes both members together.
        var order = new int[events.Length];
        var used = new bool[events.Length];
        return Search(events, order, used, 0, 3) ? order : null;
    }

    internal int Begin() => Interlocked.Increment(ref _clock);

    internal void End(int start, Action kind, int result)
    {
        var end = Begin();
        lock (_events)
            _events.Add(new Observation(start, end, kind, result));
    }

    internal Observation[] Snapshot() => [.. _events];

    private static bool Search(Observation[] events, int[] order, bool[] used, int depth, int members)
    {
        if (depth == events.Length)
            return true;

        var earliest = EarliestEnd(events, used);
        for (var i = 0; i < events.Length; i++)
        {
            var item = events[i];
            if (used[i] || item.Start > earliest)
                continue;

            used[i] = true;
            order[depth] = item.Start;
            var legal = item.Kind switch
            {
                Action.Remove => item.Result == ((members & 1) + (members >> 1)) && Search(events, order, used, depth + 1, 0),
                Action.Unknown => Search(events, order, used, depth + 1, members) || (members != 0 && Search(events, order, used, depth + 1, 0)),
                Action.Rejected => Search(events, order, used, depth + 1, members),
                Action.RestoreFirst => Search(events, order, used, depth + 1, members | 1),
                Action.RestoreSecond => Search(events, order, used, depth + 1, members | 2),
                Action.ReadFirst => item.Result == (members & 1) && Search(events, order, used, depth + 1, members),
                Action.ReadSecond => item.Result == (members & 2) && Search(events, order, used, depth + 1, members),
                _ => false,
            };
            used[i] = false;
            if (legal)
                return true;
        }

        return false;
    }

    private static int EarliestEnd(Observation[] events, bool[] used)
    {
        var earliest = int.MaxValue;
        for (var i = 0; i < events.Length; i++)
        {
            if (!used[i])
                earliest = Math.Min(earliest, events[i].End);
        }

        return earliest;
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Observation(int Start, int End, Action Kind, int Result);
}

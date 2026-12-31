using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.RegisterTestKit;

/// <summary>
/// Records one register per key. Writers use disjoint sequences of increasing positive integers.
/// Contested keys require a joint search because numeric order across clients does not imply commit order.
/// </summary>
/// <remarks>
/// Observer positions break ties in captured histories. Failed reads and definitive refusals have no effect.
/// Timed-out writes can apply after later acknowledgements or remain invisible.
/// </remarks>
internal sealed class RegisterHistory
{
    private readonly Dictionary<object, Guid> _clients = [with(ReferenceEqualityComparer.Instance)];
    private readonly List<RegisterRead> _failedReadCalls = [];
    private readonly Lock _gate = new();
    private readonly Dictionary<string, long> _latestAcknowledgedStarts = [with(StringComparer.Ordinal)];
    private readonly List<RegisterRead> _reads = [];
    private readonly List<RegisterWrite> _writes = [];
    private int _ambiguousWrites;
    private long _events;

    /// <summary>Gets the number of writes that failed, whose effect is ambiguous.</summary>
    internal int AmbiguousWrites
    {
        get
        {
            lock (_gate)
                return _ambiguousWrites;
        }
    }

    internal long EventCount => Interlocked.Read(ref _events);

    /// <summary>Gets the number of reads that failed.</summary>
    internal int FailedReads
    {
        get
        {
            lock (_gate)
                return _failedReadCalls.Count;
        }
    }

    internal string[] Keys { get; init; } = [];

    internal string? Namespace { get; init; }

    internal static IReadOnlyList<RegisterWrite> NormalizeWrites(RegisterWrite[] writes)
    {
        // Keep original timestamps for latency and fault correlation. Both replayers use the
        // same observer sequence, including distinct events sampled in one clock tick.
        var eligible = 0;
        foreach (var write in writes)
        {
            if (write.Stamp.Refused)
                continue;
            writes[eligible++] = write.Stamp.Invocation == 0 ? write : write with { Start = write.Stamp.Invocation, End = write.Stamp.Completion };
        }

        return eligible == writes.Length ? writes : new ArraySegment<RegisterWrite>(writes, 0, eligible);
    }

    internal static Task<List<string>> CheckCapturedAsync(RegisterWrite[] writes, RegisterRead[] reads, CancellationToken token)
    {
        for (var i = 0; i < reads.Length; i++)
        {
            var read = reads[i];
            if (read.Stamp.Invocation != 0)
                reads[i] = read with { Start = read.Stamp.Invocation, End = read.Stamp.Completion };
        }

        return RegisterLinearizability.CheckAsync(NormalizeWrites(writes), reads, token);
    }

    internal (Guid Client, long Invocation, long Start) Begin(object cache)
    {
        lock (_gate)
        {
            if (!_clients.TryGetValue(cache, out var id))
            {
                id = Guid.NewGuid();
                _clients.Add(cache, id);
            }

            return (id, ++_events, Stopwatch.GetTimestamp());
        }
    }

    /// <summary>Checks the recorded history with the complete per-key linearizability search.</summary>
    /// <param name="cancellationToken">Cancels the search without returning a verdict.</param>
    /// <returns>One line per violation; empty when a legal order exists.</returns>
    internal Task<List<string>> VerifyAsync(CancellationToken cancellationToken = default)
    {
        RegisterWrite[] writes;
        RegisterRead[] reads;
        lock (_gate)
        {
            writes = [.. _writes];
            reads = [.. _reads];
        }

        return CheckCapturedAsync(writes, reads, cancellationToken);
    }

    internal (long Completion, long End) End()
    {
        lock (_gate)
            return (++_events, Stopwatch.GetTimestamp());
    }

    /// <summary>Checks whether this key has an acknowledged write invoked at or after the recovery boundary.</summary>
    /// <param name="key">The recovered key.</param>
    /// <param name="timestamp">The inclusive invocation boundary.</param>
    /// <returns>Whether the key accepted a new write after recovery.</returns>
    internal bool HasAcknowledgedWriteSince(string key, long timestamp)
    {
        lock (_gate)
            return _latestAcknowledgedStarts.TryGetValue(key, out var latest) && latest >= timestamp;
    }

    internal bool HasSuccessfulReadSince(string key, long timestamp)
    {
        lock (_gate)
        {
            foreach (ref readonly var read in CollectionsMarshal.AsSpan(_reads))
            {
                if (read.Start >= timestamp && read.Observed > 0 && string.Equals(read.Key, key, StringComparison.Ordinal))
                    return true;
            }
        }

        return false;
    }

    /// <summary>Records a successful read.</summary>
    /// <param name="read">The read.</param>
    internal void RecordRead(in RegisterRead read)
    {
        lock (_gate)
            _reads.Add(read);
    }

    /// <summary>Records a failed read interval for diagnostics; it does not constrain the register state.</summary>
    /// <param name="key">The register key.</param>
    /// <param name="start">Invocation timestamp.</param>
    /// <param name="end">Failure timestamp.</param>
    /// <param name="stamp">Logical call identity and monotonic observer order.</param>
    internal void RecordReadFailure(string key, long start, long end, in RegisterStamp stamp = default)
    {
        lock (_gate)
            _failedReadCalls.Add(new RegisterRead(key, start, end, 0) { Stamp = stamp });
    }

    /// <summary>Records a write, acknowledged or failed.</summary>
    /// <param name="write">The write.</param>
    internal void RecordWrite(in RegisterWrite write)
    {
        lock (_gate)
        {
            _writes.Add(write);
            if (!write.Acked)
                _ambiguousWrites++;
            else if (!_latestAcknowledgedStarts.TryGetValue(write.Key, out var latest) || write.Start > latest)
                _latestAcknowledgedStarts[write.Key] = write.Start;
        }
    }

    /// <summary>Captures an atomic snapshot for a portable history artifact.</summary>
    /// <returns>The writes, successful reads, failed read count and failed call intervals.</returns>
    internal (RegisterWrite[] Writes, RegisterRead[] Reads, int FailedReads, RegisterRead[] FailedCalls) Snapshot()
    {
        lock (_gate)
            return ([.. _writes], [.. _reads], _failedReadCalls.Count, [.. _failedReadCalls]);
    }

    /// <summary>Counts the acknowledged writes and the successful reads that started at or after a point in time.</summary>
    /// <param name="timestamp">The point in time, in <see cref="System.Diagnostics.Stopwatch" /> ticks.</param>
    /// <returns>The number of acknowledged writes and of successful reads that started at or after it.</returns>
    internal (int AckedWrites, int Reads) StartedAfter(long timestamp)
    {
        var (writes, reads) = (0, 0);
        lock (_gate)
        {
            foreach (ref readonly var write in CollectionsMarshal.AsSpan(_writes))
                writes += write.Acked && write.Start >= timestamp ? 1 : 0;

            foreach (ref readonly var read in CollectionsMarshal.AsSpan(_reads))
                reads += read.Start >= timestamp ? 1 : 0;
        }

        return (writes, reads);
    }

    /// <summary>Describes the recorded history in one line, for assertion messages.</summary>
    /// <returns>The counts of acknowledged and failed writes, and of successful and failed reads.</returns>
    internal string Summary()
    {
        lock (_gate)
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"{_writes.Count - _ambiguousWrites} acknowledged and {_ambiguousWrites} failed writes, {_reads.Count} successful and {_failedReadCalls.Count} failed reads");
        }
    }
}

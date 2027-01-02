using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

/// <summary>External merge with at most one sorted run per binary level and one bounded batch.</summary>
internal sealed class SnapshotMerge : IDisposable
{
    private readonly SortedSet<SnapshotRow> _batch = [with(Comparer<SnapshotRow>.Create(static (left, right) => left.CompareTo(right)))];
    private readonly int _budget;
    private readonly string _directory;
    private readonly Run?[] _levels = new Run[64];
    private readonly HashSet<string> _scratch = [with(StringComparer.Ordinal)];
    private readonly CancellationToken _token;
    private long _bytes;

    internal SnapshotMerge(string directory, CancellationToken token, int budget = 8 * 1024 * 1024)
    {
        _directory = directory;
        _token = token;
        _budget = budget;
    }

    internal Action<string, bool>? ObserveSync { get; init; }

    internal long PeakBatchBytes { get; private set; }

    public void Dispose()
    {
        foreach (var path in _scratch)
            _ = FileEx.TryDeleteFile(path);
    }

    internal static void CleanupScratch(string directory)
    {
        const string prefix = "snp-merge-";
        foreach (var path in Directory.EnumerateFiles(directory, "snp-*.tmp"))
        {
            var name = Path.GetFileNameWithoutExtension(path);
            if ((name.StartsWith(prefix, StringComparison.Ordinal) && Guid.TryParseExact(name.AsSpan(prefix.Length), "N", out _)) ||
                SnapshotFileName.TryParsePartition(name, out _, out _) || SnapshotFileName.ParseIndex(name) > 0)
                _ = FileEx.TryDeleteFile(path);
        }
    }

    internal static IEnumerable<SnapshotRow> ReadPartition(SnapshotGeneration generation, int number, CancellationToken token)
    {
        foreach (var row in SnapshotRun.Read(generation.Resolve(number), generation.Parts[number], token))
        {
            if (row.Number != number || row.Deleted)
                throw new InvalidDataException("Invalid published partition member.");

            yield return row;
        }
    }

    internal SnapshotGeneration Build(int index, SnapshotRef? basis, int segment, ulong through, DateTime? expiredAsOf)
    {
        var target = new SnapshotGeneration(SnapshotFileName.BuildPath(_directory, index), through);
        var previous = LoadBase(basis);
        MergePartitions(target, previous, index, expiredAsOf, basis, segment, through);
        target.Publish(index, ObserveSync, _token);
        return target;
    }

    private static bool CanReuse(SnapshotGeneration? basis, int number, long cutoff)
    {
        var empty = basis == null || basis.Parts[number].Count == 0;
        return empty || File.Exists(basis!.Resolve(number))
            ? empty || basis!.Parts[number].EarliestExpiry > cutoff
            : throw new InvalidDataException("Missing base partition.");
    }

    private SnapshotGeneration? LoadBase(SnapshotRef? basis)
    {
        SnapshotGeneration? previous = null;
        if (basis != null)
        {
            var path = SnapshotFileName.BuildPath(_directory, basis.Index);
            previous = SnapshotGeneration.Read(path);
            if (previous == null)
                StoreFactory.ImportBaseline(path, Add, _token);
            else if (previous.Through != basis.LastAppliedSequence)
                throw new InvalidDataException("Snapshot base does not match the ledger.");
        }

        return previous;
    }

    private void MergePartitions(SnapshotGeneration target, SnapshotGeneration? previous, int index, DateTime? expiredAsOf, SnapshotRef? basis, int segment, ulong through)
    {
        WalRecovery.ReadPrefix(_directory, basis, segment, through, Apply, _token);

        var cutoff = expiredAsOf?.Ticks ?? -1;
        if (_scratch.Count == 0 && _batch.Count > 1)
        {
            // The bounded batch is sorted by partition and key. Share row references, never the merge cursor.
            var groups = new List<SnapshotRow>?[SnapshotGeneration.Width];
            foreach (var row in _batch)
                (groups[row.Number] ??= []).Add(row);

            PublishBatch(groups, MergeOne);
            return;
        }

        MergeStream(MergeOne);
        return;

        void MergeOne(int number, IEnumerable<SnapshotRow>? delta)
        {
            _token.ThrowIfCancellationRequested();
            var part = previous?.Parts[number] ?? default;
            if (delta == null && CanReuse(previous, number, cutoff))
            {
                target.Parts[number] = part;
                return;
            }

            var older = part.Count == 0 ? [] : ReadPartition(previous!, number, _token);
            var rows = SnapshotRun.Merge(older, delta ?? []);
            target.Parts[number] = PublishPartition(SnapshotGeneration.PartPath(target.Path, number), rows, index, cutoff);
        }
    }

    private void MergeStream(Action<int, IEnumerable<SnapshotRow>?> merge)
    {
        // Spilled runs have one forward-only cursor and must remain streaming.
        using var changes = Finish().GetEnumerator();
        var more = changes.MoveNext();
        for (var i = 0; i < SnapshotGeneration.Width; i++)
            merge(i, more && changes.Current.Number == i ? TakeChanges(i) : null);
        return;

        IEnumerable<SnapshotRow> TakeChanges(int number)
        {
            while (more && changes.Current.Number == number)
            {
                yield return changes.Current;
                more = changes.MoveNext();
            }
        }
    }

    private void PublishBatch(List<SnapshotRow>?[] groups, Action<int, IEnumerable<SnapshotRow>?> merge)
    {
        // Limit simultaneous partition buffers and disk flushes. Join all writers before publishing the directory.
        var options = new ParallelOptions { MaxDegreeOfParallelism = 4, CancellationToken = _token };
        try
        {
            _ = Parallel.For(0, groups.Length, options, i => merge(i, groups[i]));
        }
        catch (AggregateException error) when (error.InnerExceptions.Count == 1)
        {
            ExceptionDispatchInfo.Throw(error.InnerExceptions[0]);
        }
    }

    private SnapshotGeneration.Partition PublishPartition(string final, IEnumerable<SnapshotRow> rows, int index, long cutoff)
    {
        var temp = final + ".tmp";
        try
        {
            var result = SnapshotRun.Write(temp, rows, index, cutoff, _token, ObserveSync);
            if (result.Count == 0)
                return default;

            _ = FileEx.PublishFile(temp, final, TimeProvider.System, ObserveSync);
            return result;
        }
        finally
        {
            _ = FileEx.TryDeleteFile(temp);
        }
    }

    private void Apply(JournalRecord record, WalEntryReader? source)
    {
        var key = record.Key;
        if (record.Operation == JournalOperationKind.Remove)
        {
            Add(SnapshotRow.Create(key, []));
            return;
        }

        if (record.Operation != JournalOperationKind.Put || (source == null && record.PutEntryBytes.IsEmpty))
            throw new InvalidDataException("Unsupported incremental snapshot operation.");

        if (record.EvictedKey is { } victim)
        {
            Add(SnapshotRow.Create(key with { Key = victim }, []));
            if (string.Equals(victim, key.Key, StringComparison.Ordinal))
                return;
        }

        Add(SnapshotRow.Create(key, record.PutEntryBytes.Span, source));
    }

    private void Add(SnapshotRow row)
    {
        if (_batch.TryGetValue(row, out var old))
        {
            _ = _batch.Remove(old);
            _bytes -= old.Length + 128L;
        }

        _ = _batch.Add(row);
        _bytes += row.Length + 128L;
        PeakBatchBytes = Math.Max(PeakBatchBytes, _bytes);

        // A streamed row borrows the WAL cursor only until this call returns.
        if (_bytes < _budget && row.Source == null)
            return;

        var run = Spill(_batch);
        _batch.Clear();
        _bytes = 0;
        for (var level = 0; level < _levels.Length; level++)
        {
            if (_levels[level] is not { } older)
            {
                _levels[level] = run;
                return;
            }

            run = Combine(older, run);
            _levels[level] = null;
        }

        throw new InvalidDataException("Too many snapshot runs.");
    }

    private IEnumerable<SnapshotRow> Finish()
    {
        Run? result = null;
        foreach (var run in _levels)
        {
            if (run != null)
                result = result == null ? run : Combine(run, result);
        }

        return result == null ? _batch : SnapshotRun.Merge(Read(result), _batch);
    }

    private IEnumerable<SnapshotRow> Read(Run run) => SnapshotRun.Read(run.Path, run.Metadata, _token);

    private Run Combine(Run older, Run newer)
    {
        var result = Spill(SnapshotRun.Merge(Read(older), Read(newer)));
        Release(older);
        Release(newer);
        return result;
    }

    private void Release(Run run)
    {
        if (!FileEx.TryDeleteFile(run.Path))
            throw new IOException("Cannot release snapshot scratch file.");

        _ = _scratch.Remove(run.Path);
    }

    private Run Spill(IEnumerable<SnapshotRow> rows)
    {
        var path = PathEx.Combine(_directory, $"snp-merge-{Guid.NewGuid():N}.tmp");
        _ = _scratch.Add(path);
        return new Run(path, SnapshotRun.Write(path, rows, 0, -1, _token));
    }

    private sealed record Run(string Path, SnapshotGeneration.Partition Metadata);
}

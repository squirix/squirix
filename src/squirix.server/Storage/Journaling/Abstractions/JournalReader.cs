using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Abstractions;

internal static class JournalReader
{
    /// <summary>Lists paths of positive journal segments strictly below the replay floor, without sorting them.</summary>
    /// <param name="dataDir">The journal directory.</param>
    /// <param name="replayFromSegment">The first segment that recovery still needs.</param>
    /// <returns>The obsolete paths in directory enumeration order.</returns>
    /// <remarks>The directory listing completes before the first path is returned, so enumeration failures precede any deletion.</remarks>
    internal static IEnumerable<string> EnumerateObsoleteSegmentPaths(string dataDir, int replayFromSegment)
    {
        if (!Directory.Exists(dataDir) || !TryGetJournalFiles(dataDir, out var files))
            yield break;

        foreach (var path in files)
        {
            if (TryParseJournalSegmentIndex(Path.GetFileName(path).AsSpan(), out var index) && index >= 1 && index < replayFromSegment)
                yield return path;
        }
    }

    internal static JournalSegment[] EnumerateSegments(string dataDir, int fromSegment, bool strict = false)
    {
        string[] files;
        if (strict)
            files = Directory.GetFiles(dataDir, $"{FilePrefixes.Journal}*{FileExtensions.Journal}", SearchOption.TopDirectoryOnly);
        else if (!Directory.Exists(dataDir) || !TryGetJournalFiles(dataDir, out files) || files.Length == 0)
            return [];

        var segments = CollectSegments(files, fromSegment);
        Array.Sort(
            segments,
            static (left, right) =>
            {
                var byIndex = left.Index.CompareTo(right.Index);
                return byIndex != 0 ? byIndex : string.CompareOrdinal(left.Path, right.Path);
            });
        return segments;
    }

    /// <summary>Counts journal segment files and sums their byte lengths in a single directory enumeration.</summary>
    /// <param name="dataDir">Persistence directory containing journal segment files.</param>
    /// <returns>Segment count and total byte length of parsed journal segment files.</returns>
    internal static (int SegmentCount, long TotalBytes) GetOnDiskSegmentStats(string dataDir) =>
        !Directory.Exists(dataDir) || !TryGetJournalFiles(dataDir, out var files) ? default : SumSegmentStats(files);

    /// <summary>Returns the lowest and highest valid segment indexes.</summary>
    /// <param name="dataDir">The journal directory.</param>
    /// <returns>The boundary indexes, or zeros when no valid segment is found.</returns>
    internal static (int FirstAvailableSegment, int LastAvailableSegment) GetSegmentRange(string dataDir)
    {
        if (!Directory.Exists(dataDir) || !TryGetJournalFiles(dataDir, out var files))
            return default;

        var firstIndex = 0;
        var lastIndex = 0;
        foreach (var path in files)
        {
            if (!TryParseJournalSegmentIndex(Path.GetFileName(path.AsSpan()), out var index) || index < 1)
                continue;

            if (firstIndex == 0 || index < firstIndex)
                firstIndex = index;
            if (index > lastIndex)
                lastIndex = index;
        }

        return (firstIndex, lastIndex);
    }

    /// <summary>Checks for a segment without collecting or sorting the directory.</summary>
    /// <param name="dataDir">The journal directory.</param>
    /// <returns>Whether a file has a valid positive segment index.</returns>
    internal static bool HasSegments(string dataDir)
    {
        if (!Directory.Exists(dataDir))
            return false;

        try
        {
            var directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDir);
            foreach (var path in Directory.EnumerateFiles(directory, $"{FilePrefixes.Journal}*{FileExtensions.Journal}", SearchOption.TopDirectoryOnly))
            {
                if (TryParseJournalSegmentIndex(Path.GetFileName(path).AsSpan(), out var index) && index >= 1)
                    return true;
            }
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return false;
        }

        return false;
    }

    private static JournalSegment[] CollectSegments(string[] files, int fromSegment)
    {
        var segments = new JournalSegment[files.Length];
        var writeIndex = 0;
        for (var i = 0; i < files.Length; i++)
        {
            if (!TryParseJournalSegment(files[i], fromSegment, out var segment))
                continue;

            segments[writeIndex++] = segment;
        }

        return TrimSegments(segments, writeIndex);
    }

    private static (int SegmentCount, long TotalBytes) SumSegmentStats(string[] files)
    {
        var segmentCount = 0;
        var totalBytes = 0L;
        for (var i = 0; i < files.Length; i++)
        {
            var path = files[i];
            if (!TryParseJournalSegmentIndex(Path.GetFileName(path).AsSpan(), out var index) || index < 1)
                continue;

            segmentCount++;
            if (TryGetSegmentLength(path, out var length))
                totalBytes += length;
        }

        return (segmentCount, totalBytes);
    }

    private static JournalSegment[] TrimSegments(JournalSegment[] segments, int writeIndex)
    {
        if (writeIndex == 0)
            return [];

        if (writeIndex == segments.Length)
            return segments;

        var trimmed = new JournalSegment[writeIndex];
        segments.AsSpan(0, writeIndex).CopyTo(trimmed);
        return trimmed;
    }

    private static bool TryGetJournalFiles(string dataDir, out string[] files)
    {
        try
        {
            var validatedDataDir = FilePathValidator.ResolveValidatedDirectoryPath(dataDir);
            files = Directory.GetFiles(validatedDataDir, $"{FilePrefixes.Journal}*{FileExtensions.Journal}", SearchOption.TopDirectoryOnly);
            return true;
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            files = [];
            return false;
        }
    }

    private static bool TryGetSegmentLength(string path, out long length)
    {
        length = 0L;
        try
        {
            length = new FileInfo(path).Length;
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    private static bool TryParseJournalSegment(string path, int fromSegment, [NotNullWhen(true)] out JournalSegment? segment)
    {
        segment = null;
        if (!TryParseJournalSegmentIndex(Path.GetFileName(path).AsSpan(), out var idx))
            return false;

        if (idx < fromSegment)
            return false;

        segment = new JournalSegment { Index = idx, Path = path };
        return true;
    }

    private static bool TryParseJournalSegmentIndex(ReadOnlySpan<char> name, out int index)
    {
        index = 0;
        var prefix = FilePrefixes.Journal.AsSpan();
        var extension = FileExtensions.Journal.AsSpan();
        if (name.IsEmpty)
            return false;

        if (!name.StartsWith(prefix, StringComparison.Ordinal))
            return false;

        if (!name.EndsWith(extension, StringComparison.Ordinal))
            return false;

        var numberPart = name.Slice(prefix.Length, name.Length - prefix.Length - extension.Length);
        return !numberPart.IsEmpty && int.TryParse(numberPart, NumberStyles.None, CultureInfo.InvariantCulture, out index);
    }
}

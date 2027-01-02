using System;
using System.Globalization;
using System.IO;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Checks path characters and Windows reserved names.</summary>
internal static class ScratchPathValidation
{
    private static readonly char[] InvalidFileNameChars = Path.GetInvalidFileNameChars();
    private static readonly char[] InvalidPathChars = Path.GetInvalidPathChars();

    /// <summary>Returns whether <paramref name="segment" /> is <c language="csharp">.</c> or <c language="csharp">..</c>.</summary>
    /// <param name="segment">Path segment to test.</param>
    /// <returns><see langword="true" /> when the segment is a current- or parent-directory token.</returns>
    internal static bool IsDotOrDotDot(ReadOnlySpan<char> segment) => segment is ['.'] or ['.', '.'];

    /// <summary>Rejects invalid path characters and wildcards.</summary>
    /// <param name="path">Path to inspect.</param>
    /// <param name="paramName">Argument name for exceptions.</param>
    /// <exception cref="ArgumentException">Thrown when the path contains invalid characters or wildcards.</exception>
    internal static void ValidateNoInvalidChars(string path, string paramName)
    {
        if (path.AsSpan().IndexOfAny(InvalidPathChars) >= 0)
            throw new ArgumentException("Path contains invalid characters.", paramName);

        if (path.Contains('*', StringComparison.Ordinal) || path.Contains('?', StringComparison.Ordinal))
            throw new ArgumentException("Path must not contain wildcards (* or ?).", paramName);
    }

    internal static void ValidateSegment(ReadOnlySpan<char> segment, string paramName)
    {
        ThrowIfEmpty(segment, paramName);
        if (OperatingSystem.IsWindows())
            ValidateWindowsSegmentRules(segment, paramName);

        ThrowIfInvalidFileNameChar(segment, paramName);
    }

    private static bool IsWindowsReservedName(ReadOnlySpan<char> segment)
    {
        var name = segment;
        var dot = segment.IndexOf('.');
        if (dot > 0)
            name = segment[..dot];

        if (name.Equals("CON", StringComparison.OrdinalIgnoreCase) || name.Equals("PRN", StringComparison.OrdinalIgnoreCase) ||
            name.Equals("AUX", StringComparison.OrdinalIgnoreCase) || name.Equals("NUL", StringComparison.OrdinalIgnoreCase))
            return true;

        if (name.Length < 4)
            return false;

        var prefix = name[..3];
        return (prefix.Equals("COM", StringComparison.OrdinalIgnoreCase) || prefix.Equals("LPT", StringComparison.OrdinalIgnoreCase)) &&
               int.TryParse(name[3..], NumberStyles.Integer, CultureInfo.InvariantCulture, out var num) && num is >= 0 and <= 9;
    }

    private static void ThrowIfEmpty(ReadOnlySpan<char> segment, string paramName)
    {
        if (segment.IsEmpty)
            throw new ArgumentException("Empty segment in path.", paramName);
    }

    private static void ThrowIfInvalidFileNameChar(ReadOnlySpan<char> segment, string paramName)
    {
        if (segment.IndexOfAny(InvalidFileNameChars) >= 0)
            throw new ArgumentException("Segment contains invalid characters.", paramName);
    }

    private static void ValidateWindowsSegmentRules(ReadOnlySpan<char> segment, string paramName)
    {
        if (segment.EndsWith(' ') || segment.EndsWith('.'))
            throw new ArgumentException("Segment ends with space or dot.", paramName);

        if (IsWindowsReservedName(segment))
            throw new ArgumentException("Segment is a reserved Windows name.", paramName);
    }
}

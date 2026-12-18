using System;
using System.IO;

namespace Squirix.Server.Acorin;

/// <summary>Validates and resolves directory paths for <see cref="EngineDirectory" />.</summary>
internal static class EngineDirectoryPathValidator
{
    private static readonly StringComparison SubPathComparison =
        OperatingSystem.IsWindows() || OperatingSystem.IsMacOS() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;

    /// <summary>Validates <paramref name="path" />, optionally constrains it under <paramref name="baseDir" />, and returns the absolute path.</summary>
    /// <param name="path">Target directory path.</param>
    /// <param name="baseDir">Optional base directory; when set, the target must remain under it.</param>
    /// <param name="forbidSymlinks">When <see langword="true" />, rejects symlinks in the path chain.</param>
    /// <returns>Normalized absolute path.</returns>
    /// <exception cref="ArgumentException">Thrown when the path is empty, contains invalid characters, or has invalid segments.</exception>
    /// <exception cref="UnauthorizedAccessException">Thrown when the resolved target escapes <paramref name="baseDir" />.</exception>
    /// <exception cref="IOException">Thrown when a file exists at the target or a forbidden symlink is detected.</exception>
    internal static string ResolveValidatedDirectoryPath(string path, string? baseDir, bool forbidSymlinks)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        EnginePathValidation.ValidateNoInvalidChars(path, nameof(path));

        var baseFull = PrepareBaseDirectory(baseDir, forbidSymlinks);
        var full = ResolveFullPath(path, baseFull);

        if (baseFull != null && !IsSubPathOf(full, baseFull))
            throw new UnauthorizedAccessException("Target path escapes base directory.");

        ValidateSegments(full);

        if (forbidSymlinks)
            EngineDirectorySymlinkGuard.EnsureNoSymlinksInChain(full, baseFull);

        return File.Exists(full) ? throw new IOException("A file already exists at the target path.") : full;
    }

    private static bool IsSubPathOf(string candidateFull, string baseFull)
    {
        // The same directory is trivially "under" itself.
        var isSameDirectory = candidateFull.Equals(baseFull, SubPathComparison);

        // A trailing separator rules out partial-name matches ("/base" vs "/base2").
        var isPrefixedDirectory = baseFull.Length > 0 && baseFull[^1] == Path.DirectorySeparatorChar && candidateFull.StartsWith(baseFull, SubPathComparison);

        // Otherwise the candidate must extend the base and cut on a separator boundary.
        var extendsBeyondBase = candidateFull.Length > baseFull.Length;
        var sharesBasePrefix = extendsBeyondBase && candidateFull.AsSpan(0, baseFull.Length).Equals(baseFull.AsSpan(), SubPathComparison);
        var isNestedPath = sharesBasePrefix && EngineDirectoryPathHelpers.IsDirectorySeparator(candidateFull[baseFull.Length]);
        return isSameDirectory || isPrefixedDirectory || isNestedPath;
    }

    private static string? PrepareBaseDirectory(string? baseDir, bool forbidSymlinks)
    {
        if (string.IsNullOrWhiteSpace(baseDir))
            return null;

        EnginePathValidation.ValidateNoInvalidChars(baseDir, nameof(baseDir));
        var baseFull = Path.GetFullPath(baseDir);

        if (forbidSymlinks)
        {
            var baseInfo = new DirectoryInfo(baseFull);
            if (baseInfo.Exists && EngineDirectorySymlinkGuard.IsSymlink(baseInfo))
            {
                // Align with EnsureNoSymlinksInChain: allow only Darwin root compatibility links as DataDir bases.
                if (!EngineMacOsCompatibilitySymlink.TryFollow(baseInfo, out var resolvedBase))
                    throw new IOException("Base directory is a symlink/junction.");

                baseFull = resolvedBase;
            }
        }

        ValidateSegments(baseFull);

        EngineDirectory.CreateDirectory(baseFull, true);

        return baseFull;
    }

    private static string ResolveFullPath(string path, string? baseFull) =>
        Path.GetFullPath(Path.IsPathRooted(path) ? path : EnginePath.Combine(baseFull ?? Environment.CurrentDirectory, path));

    private static void ValidateSegments(string fullPath)
    {
        var root = Path.GetPathRoot(fullPath) ?? string.Empty;
        var rest = fullPath.AsSpan(root.Length);
        while (EnginePath.TryReadNextSegment(ref rest, out var segment))
            EnginePathValidation.ValidateSegment(segment, nameof(fullPath), false);
    }
}

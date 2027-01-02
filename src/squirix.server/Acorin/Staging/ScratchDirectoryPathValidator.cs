using System;
using System.IO;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Validates and resolves directory paths for <see cref="SafeDirectory" />.</summary>
internal static class ScratchDirectoryPathValidator
{
    internal static string ResolveValidatedDirectoryPath(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        ScratchPathValidation.ValidateNoInvalidChars(path, nameof(path));

        var full = Path.GetFullPath(Path.IsPathRooted(path) ? path : ScratchPath.Combine(Environment.CurrentDirectory, path));
        ValidateSegments(full);

        ScratchDirectorySymlinkGuard.EnsureNoSymlinksInChain(full);

        return File.Exists(full) ? throw new IOException("A file already exists at the target path.") : full;
    }

    private static void ValidateSegments(string fullPath)
    {
        var root = Path.GetPathRoot(fullPath) ?? string.Empty;
        var rest = fullPath.AsSpan(root.Length);
        while (ScratchPath.TryReadNextSegment(ref rest, out var segment))
            ScratchPathValidation.ValidateSegment(segment, nameof(fullPath));
    }
}

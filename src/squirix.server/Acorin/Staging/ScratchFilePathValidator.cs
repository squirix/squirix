using System;
using System.IO;

namespace Squirix.Server.Acorin.Staging;

/// <summary>
/// Validates operator-supplied file and directory paths before I/O.
/// Rejects <c language="csharp">.</c> / <c language="csharp">..</c> segments and invalid characters, then returns a canonical absolute path.
/// </summary>
internal static class ScratchFilePathValidator
{
    /// <summary>Validates and canonicalizes an operator-supplied directory path.</summary>
    /// <param name="path">Absolute or relative directory path.</param>
    /// <returns>Normalized absolute path.</returns>
    /// <exception cref="ArgumentException">Thrown when the path is empty, contains invalid characters, or has <c language="csharp">.</c> / <c language="csharp">..</c> segments.</exception>
    internal static string ResolveValidatedDirectoryPath(string path) => ResolveValidatedPath(path, nameof(path));

    /// <summary>Validates and canonicalizes an operator-supplied file path.</summary>
    /// <param name="path">Absolute or relative file path.</param>
    /// <returns>Normalized absolute path.</returns>
    /// <exception cref="ArgumentException">Thrown when the path is empty, contains invalid characters, or has <c language="csharp">.</c> / <c language="csharp">..</c> segments.</exception>
    internal static string ResolveValidatedFilePath(string path) => ResolveValidatedPath(path, nameof(path));

    private static string ResolveValidatedPath(string path, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        ScratchPathValidation.ValidateNoInvalidChars(path, paramName);
        ValidateRawSegments(path, paramName);
        return Path.GetFullPath(path);
    }

    private static void ValidateRawSegments(string path, string paramName)
    {
        var root = Path.GetPathRoot(path) ?? string.Empty;
        var rest = path.AsSpan(root.Length);
        while (ScratchPath.TryReadNextSegment(ref rest, out var segment))
            ScratchPathValidation.ValidateSegment(segment, paramName, true);
    }
}

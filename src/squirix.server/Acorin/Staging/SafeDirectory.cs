using System;
using System.Collections.Generic;
using System.IO;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Creates private directories and rejects symlinks and junctions.</summary>
internal static class SafeDirectory
{
    private const UnixFileMode PrivateDirectoryMode = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;

    internal static void CreateDirectory(string path)
    {
        var full = ScratchDirectoryPathValidator.ResolveValidatedDirectoryPath(path);
        var needsCreation = !Directory.Exists(full);
        if (needsCreation)
            CreateAndFlush(full);

        ScratchDirectorySymlinkGuard.EnsureRegularDirectory(full, needsCreation);
    }

    private static void CreateAndFlush(string full)
    {
        if (Directory.Exists(full))
            return;

        var missing = new List<string>();
        var current = Path.TrimEndingDirectorySeparator(full);
        while (!string.IsNullOrEmpty(current) && !Directory.Exists(current))
        {
            missing.Add(current);
            current = Path.GetDirectoryName(current);
        }

        _ = CreatePrivate(full);

        // Topmost created level first: each flush opens the parent of the directory it is given.
        for (var i = missing.Count - 1; i >= 0; i--)
            ScratchFile.FlushDirectoryEntry(missing[i]);
    }

    /// <summary>Creates a directory and every missing parent, restricted to the owner on Unix.</summary>
    /// <param name="full">The absolute directory path.</param>
    /// <returns>The information of the created, or already existing, directory.</returns>
    /// <remarks>
    /// Windows has no create mode and keeps the inherited access rules.
    /// On Unix the create mode applies only to the last level, so every missing level is created on its own, topmost first.
    /// </remarks>
    private static DirectoryInfo CreatePrivate(string full)
    {
        if (OperatingSystem.IsWindows())
            return Directory.CreateDirectory(full);

        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(full));
        if (!string.IsNullOrEmpty(parent) && !Directory.Exists(parent))
            _ = CreatePrivate(parent);

        return Directory.CreateDirectory(full, PrivateDirectoryMode);
    }
}

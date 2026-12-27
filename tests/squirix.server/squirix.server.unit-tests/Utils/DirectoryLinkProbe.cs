using System;
using System.IO;

namespace Squirix.Server.UnitTests.Utils;

internal static class DirectoryLinkProbe
{
    internal static bool TryCreateDirectoryLink(string linkPath, string targetPath)
    {
        try
        {
            _ = Directory.CreateSymbolicLink(linkPath, targetPath);
            return Directory.Exists(linkPath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            // Symlink privilege may be missing; treat as unavailable.
            return false;
        }
    }
}

using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using Squirix.Server.Acorin.Staging;

namespace Squirix.Server.Acorin.Memory;

internal static class GenerationPublisher
{
    internal static bool IsReservedStem(string stem) => stem.EndsWith(".generation", StringComparison.OrdinalIgnoreCase) ||
                                                        stem.EndsWith(".generation.pending", StringComparison.OrdinalIgnoreCase) ||
                                                        stem.EndsWith(".commit", StringComparison.OrdinalIgnoreCase) ||
                                                        stem.EndsWith(".commit.pending", StringComparison.OrdinalIgnoreCase) ||
                                                        stem.EndsWith(".values", StringComparison.OrdinalIgnoreCase) ||
                                                        stem.EndsWith(".lock", StringComparison.OrdinalIgnoreCase) || stem.EndsWith(
                                                            ".compactions",
                                                            StringComparison.OrdinalIgnoreCase);

    internal static void Publish(string pending, string active)
    {
        SyncParent(pending);
        Replace(pending, active);
        SyncParent(active);
    }

    internal static void Replace(string pending, string active)
    {
        const int replaceExisting = 1;
        bool renamed;
        if (OperatingSystem.IsWindows())
            renamed = NativeMethods.MoveFileEx(WindowsPath(pending), WindowsPath(active), replaceExisting);
        else
            renamed = NativeMethods.Rename(Encoding.UTF8.GetBytes(pending + '\0'), Encoding.UTF8.GetBytes(active + '\0')) == 0;
        if (!renamed)
            throw new IOException($"Cannot replace '{active}', OS error {Marshal.GetLastPInvokeError()}.");
    }

    internal static void SyncParent(string stem) => ScratchFile.FlushDirectoryEntry(stem);

    private static string WindowsPath(string path)
    {
        const string extended = @"\\?\";
        var full = Path.GetFullPath(path);
        return full switch
        {
            { Length: < 260 } => full,
            _ when full.StartsWith(extended, StringComparison.Ordinal) => full,
            _ when full.StartsWith(@"\\", StringComparison.Ordinal) => @"\\?\UNC\" + full[2..],
            _ => extended + full,
        };
    }
}

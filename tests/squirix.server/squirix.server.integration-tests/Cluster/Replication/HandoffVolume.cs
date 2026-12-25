using System;
using System.IO;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Detaches only the stopped voter's test volume before recovery proceeds.</summary>
internal static class HandoffVolume
{
    internal static async Task LoseVolumeAsync(TempDirectory directory, ClusterNode[] nodes, Uri stopped)
    {
        // This scenario loses the entire disk. Unlike journal recovery, it needs no parked copy.
        var volume = StoppedVolume(directory, nodes, stopped);
        using var lease = LockStoppedVolume(volume);
        Directory.Delete(volume, true);
        _ = await Assert.That(Directory.Exists(volume)).IsFalse();
    }

    internal static string ParkVolume(TempDirectory directory, ClusterNode[] nodes, Uri stopped)
    {
        var source = StoppedVolume(directory, nodes, stopped);
        using var lease = LockStoppedVolume(source);
        var destination = Path.Join(directory, "unavailable-target");
        if (Directory.Exists(destination))
            throw new IOException("The parked test volume already exists.");

        MoveContents(source, destination);
        return destination;
    }

    private static string StoppedVolume(TempDirectory directory, ClusterNode[] nodes, Uri stopped)
    {
        var index = Array.FindIndex(nodes, node => node.Uri == stopped);
        return index >= 0 && string.Equals(nodes[index].NodeId, $"n{index + 1}", StringComparison.Ordinal)
            ? Path.Join(directory, nodes[index].NodeId)
            : throw new InvalidOperationException("The stopped target is absent from the test cluster.");
    }

    private static SafeFileHandle LockStoppedVolume(string source) =>
        File.OpenHandle(Path.Join(source, DataDirectoryLock.LockFileName), FileMode.Open, FileAccess.ReadWrite, FileShare.Delete);

    private static void MoveContents(string source, string destination)
    {
        // Windows can deny renaming a parent even when an open child permits its own rename.
        // Move the actual files without copying or overwriting. A nonempty source must fail.
        _ = Directory.CreateDirectory(destination);
        foreach (var entry in new DirectoryInfo(source).GetFileSystemInfos())
        {
            if (entry.Attributes.HasFlag(FileAttributes.ReparsePoint))
                throw new IOException($"Unexpected link in test volume: {entry.FullName}");

            var target = Path.Join(destination, entry.Name);
            if (entry is DirectoryInfo)
                MoveContents(entry.FullName, target);
            else
                MoveFile(entry.FullName, target);
        }

        Directory.Delete(source);
    }

    private static void MoveFile(string source, string destination)
    {
        try
        {
            File.Move(source, destination);
        }
        catch (IOException error) when (OperatingSystem.IsWindows())
        {
            // Ask while the failing handle may still be open. A transient holder can disappear before this query.
            var holders = FileHolderDiagnostics.DescribeHolders(source) ?? "unknown";
            throw new IOException(
                $"ParkVolume failed moving '{source}' to '{destination}' (0x{error.HResult:X8}). Source holders: {holders}. Test PID: {Environment.ProcessId}.",
                error);
        }
    }
}

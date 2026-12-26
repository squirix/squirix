using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Detaches only the stopped voter's test volume before recovery proceeds.</summary>
internal static class HandoffVolume
{
    internal static async Task DamageParkedJournalAsync(string root, Guid cluster, string group, CancellationToken token)
    {
        using var lease = await LockStoppedVolumeAsync(root, token);
        var volume = RangeVolume.Preflight(root, cluster);

        // Acquire both slots before changing either. Only the open may be retried, never the header flip.
        using var first = await OpenSlotAsync(GroupStoragePaths.GetLogSlotPath(volume, group, 0), token);
        using var second = await OpenSlotAsync(GroupStoragePaths.GetLogSlotPath(volume, group, 1), token);
        token.ThrowIfCancellationRequested();
        var damaged = DamageHeader(first);
        damaged |= DamageHeader(second);
        if (!damaged)
            throw new InvalidDataException("No sealed journal was found on the stopped test voter.");
    }

    internal static async Task LoseVolumeAsync(TempDirectory directory, ClusterNode[] nodes, Uri stopped, CancellationToken token)
    {
        // This scenario loses the entire disk. Unlike journal recovery, it needs no parked copy.
        var volume = StoppedVolume(directory, nodes, stopped);
        using var lease = await LockStoppedVolumeAsync(volume, token);
        token.ThrowIfCancellationRequested();
        Directory.Delete(volume, true);
        _ = await Assert.That(Directory.Exists(volume)).IsFalse();
    }

    internal static async Task<string> ParkVolumeAsync(TempDirectory directory, ClusterNode[] nodes, Uri stopped, CancellationToken token)
    {
        var source = StoppedVolume(directory, nodes, stopped);
        using var lease = await LockStoppedVolumeAsync(source, token);
        token.ThrowIfCancellationRequested();
        var destination = Path.Join(directory, "unavailable-target");
        if (Directory.Exists(destination))
            throw new IOException("The parked test volume already exists.");

        MoveContents(source, destination);
        return destination;
    }

    private static bool DamageHeader(SafeFileHandle? journal)
    {
        Span<byte> header = stackalloc byte[1];
        if (journal == null || RandomAccess.Read(journal, header, 0) != 1)
            return false;

        header[0] ^= 0xff;
        RandomAccess.Write(journal, header, 0);
        return true;
    }

    private static Task<SafeFileHandle> LockStoppedVolumeAsync(string source, CancellationToken token) =>
        OpenStoppedFileAsync(Path.Join(source, DataDirectoryLock.LockFileName), FileShare.Delete, token);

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

    private static async Task<SafeFileHandle?> OpenSlotAsync(string path, CancellationToken token)
    {
        try
        {
            return await OpenStoppedFileAsync(path, FileShare.None, token);
        }
        catch (FileNotFoundException)
        {
            return null;
        }
    }

    private static async Task<SafeFileHandle> OpenStoppedFileAsync(string path, FileShare share, CancellationToken token)
    {
        const int sharingViolation = -2147024864; // ERROR_SHARING_VIOLATION (0x80070020)
        token.ThrowIfCancellationRequested();
        try
        {
            return File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, share);
        }
        catch (IOException error) when (OperatingSystem.IsWindows() && error.HResult == sharingViolation)
        {
            var first = FileHolderDiagnostics.DescribeHolders(path) ?? FileEx.UnknownHolders;
            TestContext.GetRequiredCurrent().Output.WriteLine($"Stopped volume file '{path}' busy. Holders: {first}. Test PID: {Environment.ProcessId}.");
            var failure = error;
            for (var attempt = 1; attempt < FileEx.PublishAttempts; attempt++)
            {
                await Task.Delay(FileEx.PublishRetryDelay, TimeProvider.System, token);
                try
                {
                    return File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, share);
                }
                catch (FileNotFoundException missing)
                {
                    throw new IOException($"Previously locked file '{path}' disappeared. First holders: {first}.", missing);
                }
                catch (IOException busy) when (busy.HResult == sharingViolation)
                {
                    failure = busy;
                }
            }

            var last = FileHolderDiagnostics.DescribeHolders(path) ?? FileEx.UnknownHolders;
            throw new IOException($"Cannot open '{path}' after {FileEx.PublishAttempts} attempts. First holders: {first}. Last holders: {last}. Test PID: {Environment.ProcessId}.", failure);
        }
    }

    private static string StoppedVolume(TempDirectory directory, ClusterNode[] nodes, Uri stopped)
    {
        var index = Array.FindIndex(nodes, node => node.Uri == stopped);
        return index >= 0 && string.Equals(nodes[index].NodeId, $"n{index + 1}", StringComparison.Ordinal)
            ? Path.Join(directory, nodes[index].NodeId)
            : throw new InvalidOperationException("The stopped target is absent from the test cluster.");
    }
}

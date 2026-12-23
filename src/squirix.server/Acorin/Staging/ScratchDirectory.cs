using System;
using System.IO;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin.Memory;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Owns a unique scratch directory and allows later processes to reclaim its files.</summary>
internal sealed class ScratchDirectory : IDisposable
{
    private const string Prefix = "squirix-acorin-v2-";
    private const string LeaseSuffix = ".lease";
    private const string PayloadName = "payloads";
    private const int MaxRootLinks = 40;

    private readonly SafeFileHandle _lease;
    private readonly IDiagnosticSink _logger;

    private ScratchDirectory(string path, SafeFileHandle lease, IDiagnosticSink logger)
    {
        Path = path;
        _lease = lease;
        _logger = logger;
    }

    internal string Path { get; }

    internal string PayloadPath => System.IO.Path.Join(Path, PayloadName);

    /// <summary>Gets the exclusive lease sharing mode, allowing deletion of the locked file on Windows.</summary>
    private static FileShare LeaseShare => OperatingSystem.IsWindows() ? FileShare.Delete : FileShare.None;

    public void Dispose()
    {
        if (!_lease.IsClosed)
            Release(_logger, Path, _lease);
    }

    internal static ScratchDirectory Create(IDiagnosticSink logger, string root) => Create(logger, root, OpenNewLease);

    internal static ScratchDirectory Create(IDiagnosticSink logger, string root, Func<string, SafeFileHandle> createLease)
    {
        root = ResolveRoot(System.IO.Path.GetFullPath(root), MaxRootLinks);
        ScratchDirectorySymlinkGuard.EnsureNoSymlinksInChain(root, null);
        Reclaim(logger, root);

        while (true)
        {
            var path = System.IO.Path.Join(root, Prefix + Guid.NewGuid().ToString("N"));
            var marker = path + LeaseSuffix;
            SafeFileHandle lease;
            try
            {
                lease = createLease(marker);
            }
            catch (IOException error) when (IsLockViolation(error.HResult))
            {
                // On Unix, a reclaimer can lock the new lease between open and flock.
                continue;
            }

            if (!File.Exists(marker))
            {
                // A successful flock can still refer to a lease that a reclaimer unlinked.
                lease.Dispose();
                continue;
            }

            try
            {
                _ = SafeDirectory.CreateDirectory(path);
                return new ScratchDirectory(path, lease, logger);
            }
            catch
            {
                Release(logger, path, lease);
                throw;
            }
        }
    }

    private static string ResolveRoot(string path, int linksRemaining)
    {
        var current = System.IO.Path.GetPathRoot(path)!;
        var relative = path.AsSpan(current.Length);
        while (ScratchPath.TryReadNextSegment(ref relative, out var segment))
        {
            current = System.IO.Path.Join(current.AsSpan(), segment);
            var directory = new DirectoryInfo(current);
            if (!directory.Exists || !ScratchDirectorySymlinkGuard.IsSymlink(directory))
                continue;
            if (linksRemaining-- == 0)
                throw new IOException("Too many symbolic links in the scratch root.");
            var target = directory.ResolveLinkTarget(true);
            if (target == null || !Directory.Exists(target.FullName))
                throw new DirectoryNotFoundException($"Scratch root link '{current}' does not resolve to a directory.");
            current = ResolveRoot(target.FullName, linksRemaining);
        }

        return current;
    }

    private static SafeFileHandle OpenNewLease(string path) =>
        ScratchFile.OpenPrivate(path, FileMode.CreateNew, FileAccess.ReadWrite, LeaseShare);

    private static bool LockIsEnforced(string path)
    {
        try
        {
            using var probe = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, LeaseShare);
            return false;
        }
        catch (IOException error) when (IsLockViolation(error.HResult))
        {
            return true;
        }
    }

    private static bool IsLockViolation(int result)
    {
        const int sharingViolation = -2147024864;
        const int lockViolation = -2147024863;
        if (OperatingSystem.IsWindows())
            return result is sharingViolation or lockViolation;
        var wouldBlock = OperatingSystem.IsLinux() ? 11 : 35;
        return result == wouldBlock;
    }

    private static void Reclaim(IDiagnosticSink logger, string root)
    {
        foreach (var marker in Directory.EnumerateFiles(root, Prefix + "*" + LeaseSuffix))
        {
            var name = System.IO.Path.GetFileName(marker).AsSpan();
            if (!name.StartsWith(Prefix, StringComparison.Ordinal) ||
                !name.EndsWith(LeaseSuffix, StringComparison.Ordinal) ||
                !Guid.TryParseExact(name[Prefix.Length..^LeaseSuffix.Length], "N", out _))
                continue;

            var directory = marker[..^LeaseSuffix.Length];
            try
            {
                if (ScratchDirectorySymlinkGuard.IsSymlink(new FileInfo(marker)))
                    continue;

                using var candidate = File.OpenHandle(marker, FileMode.Open, FileAccess.ReadWrite, LeaseShare);

                // Probe the existing file so cleanup can start even when no new entry fits on disk.
                if (LockIsEnforced(marker) && File.Exists(marker) &&
                    !ScratchDirectorySymlinkGuard.IsSymlink(new FileInfo(marker)))
                    DeleteScratch(logger, directory, true);
            }
            catch (Exception error) when (error is IOException or UnauthorizedAccessException)
            {
                // Another node still holds the lease, or this candidate cannot be accessed.
            }
        }
    }

    private static void Release(IDiagnosticSink logger, string path, SafeFileHandle lease)
    {
        try
        {
            DeleteScratch(logger, path, false);
        }
        finally
        {
            lease.Dispose();
        }
    }

    private static void DeleteScratch(IDiagnosticSink logger, string path, bool reclaiming)
    {
        try
        {
            // File.GetAttributes distinguishes a missing directory from a dangling link.
            if (ScratchDirectorySymlinkGuard.IsSymlink(new DirectoryInfo(path), static entry => entry.LinkTarget, static entry => File.GetAttributes(entry.FullName)))
                throw new IOException("Target directory is a symlink/junction.");

            var stem = System.IO.Path.Join(path, PayloadName);
            DeleteFiles(stem + ".compactions");
            DeleteSegmentCompactions(stem);

            // Earlier generation tests used a different stem. Only reclaim these known
            // directories after acquiring and verifying the abandoned lease.
            if (reclaiming)
                DeleteSegmentCompactions(System.IO.Path.Join(path, "engine"));

            DeleteFiles(path);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            ScratchDiagnostics.ScratchDirectoryCleanupDeferred(logger, path, error);
            return;
        }

        try
        {
            File.Delete(path + LeaseSuffix);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            ScratchDiagnostics.ScratchLeaseDeleteFailed(logger, path, error);
        }
    }

    private static void DeleteSegmentCompactions(string stem)
    {
        for (var segment = 0; segment < BackingStores.SegmentCount; segment++)
            DeleteFiles(BackingStores.SegmentStem(stem, segment) + ".compactions");
    }

    private static void DeleteFiles(string path)
    {
        if (!Directory.Exists(path))
            return;
        ScratchDirectorySymlinkGuard.EnsureRegularDirectory(path, false, true);
        foreach (var file in Directory.EnumerateFiles(path))
            File.Delete(file);
        Directory.Delete(path);
    }
}

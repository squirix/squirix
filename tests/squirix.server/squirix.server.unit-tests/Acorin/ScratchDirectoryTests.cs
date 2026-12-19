using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Exceptions;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Verifies scratch startup reclamation and lease ownership.</summary>
public sealed class ScratchDirectoryTests
{
    /// <summary>Startup reclaims an abandoned lease and leaves an in-progress creator's lease alone.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not enforce lease sharing.</exception>
    [Test]
    public async Task StartupReclaimsAbandonedLeaseOnly()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            var abandoned = NewScratchPath(root.FullName) + ".lease";
            using (CreateLease(abandoned))
                RequireExclusiveLease(abandoned);

            var creating = NewScratchPath(root.FullName) + ".lease";
            using var owner = CreateLease(creating);
            using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName);

            _ = await Assert.That(File.Exists(abandoned)).IsFalse();
            _ = await Assert.That(File.Exists(creating)).IsTrue();
        }
        finally
        {
            root.Delete(true);
        }
    }

    /// <summary>Startup frees abandoned files before making its first lease allocation.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not enforce lease sharing.</exception>
    [Test]
    public async Task StartupReclaimsBeforeLeaseAllocation()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            var abandoned = NewScratchPath(root.FullName);
            _ = Directory.CreateDirectory(abandoned);
            var marker = abandoned + ".lease";
            using (CreateLease(marker))
                RequireExclusiveLease(marker);

            await WriteGenerationFilesAsync(abandoned);
            var allocationAttempts = 0;
            using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName, AllocateLease);
            _ = await Assert.That(allocationAttempts).IsEqualTo(1);
            _ = await Assert.That(Directory.Exists(next.Path)).IsTrue();

            SafeFileHandle AllocateLease(string path)
            {
                allocationAttempts++;
                return AllocateAfterReclaim(path, abandoned);
            }
        }
        finally
        {
            root.Delete(true);
        }
    }

    /// <summary>Disposal removes legacy and segmented generations before releasing the scratch lease.</summary>
    [Test]
    public async Task DisposeRemovesSegmentCompactions()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            string path;
            using (var scratch = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName))
            {
                path = scratch.Path;
                await WriteGenerationFilesAsync(path);
            }

            _ = await Assert.That(Directory.Exists(path)).IsFalse();
            _ = await Assert.That(File.Exists(path + ".lease")).IsFalse();
        }
        finally
        {
            root.Delete(true);
        }
    }

    /// <summary>A creator retries when the file it locked has already been unlinked.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not support Unix unlink semantics.</exception>
    [Test]
    public async Task StartupRetriesAfterLeaseIsUnlinked()
    {
        if (OperatingSystem.IsWindows())
            throw new SkipTestException("The test requires Unix unlink semantics.");

        var root = Directory.CreateTempSubdirectory();
        try
        {
            string? unlinked = null;
            using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName, AllocateLease);
            _ = await Assert.That(unlinked).IsNotNull();
            _ = await Assert.That(Directory.Exists(unlinked![..^".lease".Length])).IsFalse();
            _ = await Assert.That(Directory.Exists(next.Path)).IsTrue();
            _ = await Assert.That(File.Exists(next.Path + ".lease")).IsTrue();

            SafeFileHandle AllocateLease(string path)
            {
                var lease = CreateLease(path);
                if (unlinked != null)
                    return lease;

                try
                {
                    File.Delete(path);
                    unlinked = path;
                    return lease;
                }
                catch
                {
                    lease.Dispose();
                    throw;
                }
            }
        }
        finally
        {
            root.Delete(true);
        }
    }

    /// <summary>A scratch root below a Unix symlink uses the real directory.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform lacks Unix symlink semantics.</exception>
    [Test]
    public async Task StartupResolvesScratchRootAlias()
    {
        if (OperatingSystem.IsWindows())
            throw new SkipTestException("The test uses Unix symbolic links.");

        var root = Directory.CreateTempSubdirectory();
        try
        {
            var target = Directory.CreateDirectory(Path.Join(root.FullName, "target"));
            _ = Directory.CreateDirectory(Path.Join(target.FullName, "scratch"));
            var alias = Path.Join(root.FullName, "alias");
            _ = Directory.CreateSymbolicLink(alias, target.FullName);
            using var scratch = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), Path.Join(alias, "scratch"));

            var expected = Path.Join(target.FullName, "scratch", Path.GetFileName(scratch.Path));
            _ = await Assert.That(Directory.Exists(expected)).IsTrue();
            _ = await Assert.That(File.Exists(expected + ".lease")).IsTrue();
        }
        finally
        {
            root.Delete(true);
        }
    }

    internal static void RequireExclusiveLease(string path)
    {
        try
        {
            using var probe = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException)
        {
            return;
        }

        throw new SkipTestException("The scratch filesystem or runtime does not enforce exclusive lease access.");
    }

    private static async Task WriteGenerationFilesAsync(string root)
    {
        var stem = Path.Join(root, "payloads");
        await File.WriteAllBytesAsync(stem, [1], CancellationToken.None);
        var legacy = Directory.CreateDirectory(stem + ".compactions");
        await File.WriteAllBytesAsync(Path.Join(legacy.FullName, "index"), [1], CancellationToken.None);
        for (var segment = 0; segment < 8; segment++)
        {
            var compacted = Directory.CreateDirectory(stem + $"-segment-{segment}.compactions");
            await File.WriteAllBytesAsync(Path.Join(compacted.FullName, "values.ext-00000000"), [1], CancellationToken.None);
        }
    }

    private static string NewScratchPath(string root) => Path.Join(root, "squirix-acorin-v2-" + Guid.NewGuid().ToString("N"));

    /// <summary>Simulates allocation failure while the abandoned scratch entries still exist.</summary>
    /// <param name="path">Path to the new lease.</param>
    /// <param name="abandoned">Path to the abandoned scratch directory.</param>
    /// <returns>The opened lease handle.</returns>
    /// <exception cref="IOException">Thrown when abandoned entries still occupy capacity or lease creation fails.</exception>
    private static SafeFileHandle AllocateAfterReclaim(string path, string abandoned) =>
        Directory.Exists(abandoned) || File.Exists(abandoned + ".lease")
            ? throw new IOException("Scratch capacity has not been reclaimed.")
            : CreateLease(path);

    private static SafeFileHandle CreateLease(string path) => FileEx.OpenPrivate(
        path,
        FileMode.CreateNew,
        FileAccess.ReadWrite,
        OperatingSystem.IsWindows() ? FileShare.Delete : FileShare.None);
}

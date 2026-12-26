using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.IO;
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
        using var root = new TempDirectory("scratch");
        var abandoned = NewScratchPath(root) + ".lease";
        using (CreateLease(abandoned))
            RequireExclusiveLease(abandoned);

        var creating = NewScratchPath(root) + ".lease";
        using var owner = CreateLease(creating);
        using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root);

        _ = await Assert.That(File.Exists(abandoned)).IsFalse();
        _ = await Assert.That(File.Exists(creating)).IsTrue();
    }

    /// <summary>Startup frees abandoned files before making its first lease allocation.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not enforce lease sharing.</exception>
    [Test]
    public async Task StartupReclaimsBeforeLeaseAllocation()
    {
        using var root = new TempDirectory("scratch");
        var abandoned = NewScratchPath(root);
        _ = Directory.CreateDirectory(abandoned);
        var marker = abandoned + ".lease";
        using (CreateLease(marker))
            RequireExclusiveLease(marker);

        await WriteGenerationFilesAsync(abandoned);
        var allocationAttempts = 0;
        using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root, AllocateLease);
        _ = await Assert.That(allocationAttempts).IsEqualTo(1);
        _ = await Assert.That(Directory.Exists(next.Path)).IsTrue();
        return;

        SafeFileHandle AllocateLease(string path)
        {
            allocationAttempts++;
            return AllocateAfterReclaim(path, abandoned);
        }
    }

    /// <summary>Only orphaned generation-test segments can be reclaimed, even when several owners share a root.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not enforce lease sharing.</exception>
    [Test]
    public async Task ReclaimsOnlyAbandonedEngineSegments()
    {
        using var root = new TempDirectory("scratch");
        var logger = new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance);
        var active = NewScratchPath(root);
        using var owner = CreateLease(active + ".lease");
        RequireExclusiveLease(active + ".lease");
        var held = Directory.CreateDirectory(Path.Join(active, "engine-segment-0.compactions"));
        var live = Path.Join(held.FullName, "index");
        await File.WriteAllTextAsync(live, "active", CancellationToken.None);
        var abandoned = NewScratchPath(root);
        CreateLease(abandoned + ".lease").Dispose();
        var stale = Directory.CreateDirectory(Path.Join(abandoned, "engine-segment-2.compactions"));
        await File.WriteAllTextAsync(Path.Join(stale.FullName, "index"), "old", CancellationToken.None);
        var unrelated = NewScratchPath(root);
        CreateLease(unrelated + ".lease").Dispose();
        var other = Directory.CreateDirectory(Path.Join(unrelated, "unknown.compactions"));
        var sentinel = Path.Join(other.FullName, "keep");
        await File.WriteAllTextAsync(sentinel, "keep", CancellationToken.None);

        using var next = ScratchDirectory.Create(logger, root);
        _ = await Assert.That(Directory.Exists(abandoned)).IsFalse();
        _ = await Assert.That(File.Exists(abandoned + ".lease")).IsFalse();
        _ = await Assert.That(File.Exists(active + ".lease")).IsTrue();
        _ = await Assert.That(await File.ReadAllTextAsync(live, CancellationToken.None)).IsEqualTo("active");
        _ = await Assert.That(await File.ReadAllTextAsync(sentinel, CancellationToken.None)).IsEqualTo("keep");
        _ = await Assert.That(File.Exists(unrelated + ".lease")).IsTrue();
    }

    /// <summary>Disposal removes legacy and segmented generations before releasing the scratch lease.</summary>
    [Test]
    public async Task DisposeRemovesSegmentCompactions()
    {
        using var root = new TempDirectory("scratch");
        string path;
        using (var scratch = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root))
        {
            path = scratch.Path;
            await WriteGenerationFilesAsync(path);
        }

        _ = await Assert.That(Directory.Exists(path)).IsFalse();
        _ = await Assert.That(File.Exists(path + ".lease")).IsFalse();
    }

    /// <summary>A creator retries when the file it locked has already been unlinked.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not support Unix unlink semantics.</exception>
    [Test]
    public async Task StartupRetriesAfterLeaseIsUnlinked()
    {
        if (OperatingSystem.IsWindows())
            throw new SkipTestException("The test requires Unix unlink semantics.");

        using var root = new TempDirectory("scratch");
        string? unlinked = null;
        using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root, AllocateLease);
        _ = await Assert.That(unlinked).IsNotNull();
        _ = await Assert.That(Directory.Exists(unlinked![..^".lease".Length])).IsFalse();
        _ = await Assert.That(Directory.Exists(next.Path)).IsTrue();
        _ = await Assert.That(File.Exists(next.Path + ".lease")).IsTrue();
        return;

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

    /// <summary>A scratch root below a Unix symlink uses the real directory.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform lacks Unix symlink semantics.</exception>
    [Test]
    public async Task StartupResolvesScratchRootAlias()
    {
        if (OperatingSystem.IsWindows())
            throw new SkipTestException("The test uses Unix symbolic links.");

        using var root = new TempDirectory("scratch");
        var target = Directory.CreateDirectory(Path.Join(root, "target"));
        _ = Directory.CreateDirectory(Path.Join(target.FullName, "scratch"));
        var alias = Path.Join(root, "alias");
        _ = Directory.CreateSymbolicLink(alias, target.FullName);
        using var scratch = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), Path.Join(alias, "scratch"));

        var expected = Path.Join(target.FullName, "scratch", Path.GetFileName(scratch.Path));
        _ = await Assert.That(Directory.Exists(expected)).IsTrue();
        _ = await Assert.That(File.Exists(expected + ".lease")).IsTrue();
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

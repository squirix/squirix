using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Node.Services;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Interrupts an isolated process at a named WAL boundary and starts two fresh readers and writers.</summary>
public sealed partial class WalCrashTests : IsolatedStorageTestBase
{
    private const string ChildDirectory = "SQUIRIX_WAL_CRASH_DIRECTORY";
    private const string ChildStage = "SQUIRIX_WAL_CRASH_STAGE";
    private const string ChildPhase = "SQUIRIX_WAL_CRASH_PHASE";
    private const string Marker = "SQUIRIX_WAL_BARRIER=";

    private enum Stage
    {
        LostReplicaReply = 0,
        BeforeTake = 1,
        BeforeHandoff = 2,
        PartialBlock = 3,
        BeforeSync = 4,
        BeforeApply = 5,
        BeforeReply = 6,
        PartialSnapshot = 7,
        PartialManifest = 8,
        BeforeReclaim = 9,
        AfterReclaim = 10,
        SessionBeforeSync = 11,
        SessionBeforeApply = 12,
        CapacityBeforeApply = 13,
        PartitionSyncBefore = 14,
        PartitionSyncAfter = 15,
        PartitionRenameBeforeSync = 16,
        PartitionRenameAfterSync = 17,
        DirectorySyncBefore = 18,
        DirectorySyncAfter = 19,
        DirectoryRenameBeforeSync = 20,
        DirectoryRenameAfterSync = 21,
        TornGenerationDirectory = 22,
        TornGenerationSlot = 23,
        PrimarySyncBefore = 24,
        PrimarySyncAfter = 25,
        MirrorSyncBefore = 26,
        MirrorSyncAfter = 27,
        PartDeleteBefore = 28,
        PartDeleteAfter = 29,
        SegmentDeleteBefore = 30,
        SegmentDeleteAfter = 31,
    }

    /// <summary>Each image must recover twice, including a new durable write between the two starts.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The child missed the requested barrier.</exception>
    [Test]
    [NotInParallel]
    public async Task CrashAndRestart(CancellationToken token)
    {
        if (Environment.GetEnvironmentVariable(ChildDirectory) is { Length: > 0 } directory)
        {
            var stage = Enum.Parse<Stage>(Environment.GetEnvironmentVariable(ChildStage)!);
            var phase = Environment.GetEnvironmentVariable(ChildPhase)!;
            if (string.Equals(phase, "write", StringComparison.Ordinal))
            {
                if (stage >= Stage.PartitionSyncBefore)
                    await GenerationCrash.InterruptGenerationAsync(directory, stage, false, token);
                else if (stage == Stage.CapacityBeforeApply)
                    await InterruptCapacityAsync(directory, token);
                else if (IsCheckpoint(stage))
                    await InterruptCheckpointAsync(directory, stage, token);
                else if (stage is Stage.SessionBeforeSync or Stage.SessionBeforeApply)
                    await InterruptSessionAsync(directory, stage, token);
                else
                    await InterruptWriteAsync(directory, stage, token);

                throw new InvalidOperationException($"Missed WAL barrier {stage}.");
            }

            var result = await RestartAsync(directory, stage, string.Equals(phase, "second", StringComparison.Ordinal), token);
            Signal(result);
            return;
        }

        foreach (var name in Enum.GetNames<Stage>())
        {
            var stage = Enum.Parse<Stage>(name);
            var root = Directory.CreateDirectory(Path.Join(Dir, name)).FullName;
            var data = Directory.CreateDirectory(Path.Join(root, "data")).FullName;
            var barrier = await RunChildAsync(data, stage, "write", token);
            _ = await Assert.That(barrier).IsEqualTo(name);
            var first = await RunChildAsync(data, stage, "first", token);
            var second = await RunChildAsync(data, stage, "second", token);
            _ = await Assert.That(second).IsEqualTo(first).Because(name);
        }
    }

    private static bool IsCheckpoint(Stage stage) => stage is Stage.PartialSnapshot or Stage.PartialManifest or Stage.BeforeReclaim or Stage.AfterReclaim;

    private static async Task<string> RunChildAsync(string data, Stage stage, string phase, CancellationToken token)
    {
        var writing = string.Equals(phase, "write", StringComparison.Ordinal);
        var info = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        info.ArgumentList.Add("exec");
        info.ArgumentList.Add(Path.Join(AppContext.BaseDirectory, "Squirix.Server.UnitTests.dll"));
        info.ArgumentList.Add("--treenode-filter");
        info.ArgumentList.Add("/*/*/WalCrashTests/CrashAndRestart");
        info.ArgumentList.Add("--results-directory");
        info.ArgumentList.Add(Path.Join(Path.GetDirectoryName(data), phase));
        info.Environment[ChildDirectory] = data;
        info.Environment[ChildStage] = Enum.GetName(stage)!;
        info.Environment[ChildPhase] = phase;
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
        budget.CancelAfter(TimeSpan.FromSeconds(30));
        using var child = ThrowHelper.Required(Process.Start(info), "Cannot start the WAL crash child.");
        var errors = child.StandardError.ReadToEndAsync(CancellationToken.None);
        var output = new System.Text.StringBuilder();
        try
        {
            string? observed = null;
            while (await child.StandardOutput.ReadLineAsync(budget.Token) is { } line)
            {
                if (!line.StartsWith(Marker, StringComparison.Ordinal))
                {
                    _ = output.AppendLine(line);
                    continue;
                }

                observed = line[Marker.Length..];
                if (writing)
                {
                    child.Kill(true);
                    break;
                }
            }

            await child.WaitForExitAsync(budget.Token);
            var diagnostics = await errors;
            return observed == null || (child.ExitCode == 0) == writing
                ? throw new InvalidOperationException($"WAL {stage}/{phase}, exit {child.ExitCode}: {output} {diagnostics}")
                : observed;
        }
        catch (OperationCanceledException error) when (budget.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new TimeoutException($"WAL child timed out at {stage}/{phase}. Output: {output}", error);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(true);
                await child.WaitForExitAsync(CancellationToken.None);
            }
        }
    }

    private static void Signal(string message) =>
        // The test runner can leave a progress line open on the same redirected stream.
        ChildOutput.Stream.Write(System.Text.Encoding.UTF8.GetBytes(Environment.NewLine + Marker + message + Environment.NewLine));

    private static void Park(Stage stage)
    {
        Signal(Enum.GetName(stage)!);
        using var stop = new ManualResetEventSlim();
        _ = stop.Wait(TimeSpan.FromSeconds(30), CancellationToken.None);
        throw new TimeoutException($"The parent did not terminate the WAL child at {stage}.");
    }

    private static async Task AssertCheckpointAsync(string data, Stage stage, bool second)
    {
        var reclaimed = stage is Stage.BeforeReclaim or Stage.AfterReclaim;
        var selected = SlotFile.Read(Path.Join(data, Ledger.CurrentFileName));
        _ = await Assert.That(selected.State.LastSnapshot?.Index).IsEqualTo(reclaimed ? 2 : 1);
        if (!second)
            _ = await Assert.That(File.Exists(JournalPaths.BuildSegmentPath(data, 1))).IsEqualTo(stage != Stage.AfterReclaim);
    }

    private static async Task<string> RestartAsync(string data, Stage stage, bool second, CancellationToken token)
    {
        if (stage >= Stage.PartitionSyncBefore)
            return await GenerationCrash.RestartGenerationAsync(data, stage, second, token);

        var kit = new JournalReplayKit(data);
        if (stage == Stage.CapacityBeforeApply)
            return await RecoverCapacityAsync(data, kit, second, token);
        if (stage == Stage.LostReplicaReply)
            return await ReplicaCrashRetry.RestartAsync(data, second, token);

        var checkpoint = IsCheckpoint(stage);
        if (checkpoint)
            await AssertCheckpointAsync(data, stage, second);

        var cache = await kit.RecoverAsync(TimeProvider.System, token);
        var anchor = await Assert.That(cache.GetEntry(CacheKey.Default("anchor"), token)).IsNotNull();
        _ = await Assert.That(anchor.Value).IsEqualTo("ack");
        if (stage is Stage.SessionBeforeSync or Stage.SessionBeforeApply)
            return await VerifySessionAsync(kit, cache, stage, second, token);

        var replacement = cache.GetEntry(CacheKey.Default("replacement"), token);
        var victim = cache.GetEntry(CacheKey.Default("victim"), token);
        var survived = replacement != null;
        if (stage != Stage.BeforeSync)
            _ = await Assert.That(survived).IsEqualTo(stage is Stage.BeforeApply or Stage.BeforeReply);

        _ = await Assert.That(victim?.Value).IsEqualTo(survived ? null : "old");
        if (survived)
        {
            _ = await Assert.That(replacement!.Value).IsEqualTo("new");
            _ = await Assert.That(replacement.Version).IsEqualTo(73);
            _ = await Assert.That(replacement.ExpiresUtc).IsEqualTo(Deadline);
        }

        _ = await Assert.That(cache.GetEntry(CacheKey.Default("tail"), token)?.Value).IsEqualTo(checkpoint ? "suffix" : null);
        _ = await Assert.That(cache.GetEntry(CacheKey.Default("probe"), token)?.Value).IsEqualTo(second ? "restart" : null);
        await VerifySequenceAsync(kit, second, checkpoint || survived ? 4UL : 3UL, token);
        return survived ? "new" : "old";
    }

    private static async Task<string> VerifySessionAsync(JournalReplayKit kit, ICacheOwner<string> cache, Stage stage, bool second, CancellationToken token)
    {
        var a = cache.GetEntry(CacheKey.Default("a"), token);
        var b = cache.GetEntry(CacheKey.Default("b"), token);
        if (stage == Stage.SessionBeforeApply || b != null)
            _ = await Assert.That(b?.Value).IsEqualTo("second");
        if (stage == Stage.SessionBeforeApply || b != null || a != null)
            _ = await Assert.That(a?.Value).IsEqualTo("first");

        var count = (a == null ? 0UL : 1UL) + (b == null ? 0UL : 1UL);
        _ = await Assert.That(cache.GetEntry(CacheKey.Default("probe"), token)?.Value).IsEqualTo(second ? "restart" : null);
        await VerifySequenceAsync(kit, second, 2UL + count, token);
        return count.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task VerifySequenceAsync(JournalReplayKit kit, bool second, ulong expected, CancellationToken token)
    {
        using var ledger = new Ledger(kit.Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(kit.Persistence, ledger, TimeProvider.System, token);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(second ? expected + 1 : expected);
        if (!second)
            await journal.AppendPutAsync(CacheKey.Default("probe"), JournalEntryPayloadKit.EncodePut("restart"), token);
    }

    private static class ChildOutput
    {
        internal static readonly Stream Stream = Console.OpenStandardOutput();
    }
}

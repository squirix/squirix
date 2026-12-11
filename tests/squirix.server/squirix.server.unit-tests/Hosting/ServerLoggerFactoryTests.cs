using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks the structured log contract consumed by disk-recovery diagnostics.</summary>
public sealed class ServerLoggerFactoryTests
{
    /// <summary>An existing category observes replacement of an environment-specific settings file.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FileReplacementRefreshesExistingCategory(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("squirix-console-reload");
        var target = Path.Join(directory, "appsettings.Test.json");
        await File.WriteAllTextAsync(target, """{"Logging":{"LogLevel":{"Squirix":"Warning"}}}""", cancellationToken);
        using var settings = new ServerLoggingSettings(Path.Join(directory, "defaults.json"), directory, "Test");
        using var factory = new ServerLoggerFactory(settings, static _ => { });
        var logger = factory.CreateLogger("Squirix.Reload");
        _ = await Assert.That(logger.IsEnabled(ServerLogLevel.Debug)).IsFalse();

        var reloaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        settings.Changed += (_, _) =>
        {
            if (logger.IsEnabled(ServerLogLevel.Debug))
                _ = reloaded.TrySetResult();
        };

        var replacement = Path.Join(directory, "new.json");
        await File.WriteAllTextAsync(replacement, """{"Logging":{"LogLevel":{"Squirix":"Debug"}}}""", cancellationToken);
        File.Move(target, Path.Join(directory, "previous.json"));
        File.Move(replacement, target);
        await reloaded.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(logger.IsEnabled(ServerLogLevel.Debug)).IsTrue();
    }

    /// <summary>Server startup uses a warning threshold with packaged and fallback defaults.</summary>
    /// <param name="packagedDefaults">Whether the packaged settings file is available.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task StartupLogsWarningsAndErrors(bool packagedDefaults, CancellationToken cancellationToken)
    {
        const string category = "Squirix.Startup";
        using var directory = new TempDirectory("squirix-startup-logging");
        var defaults = packagedDefaults
            ? Path.Join(RepositoryPaths.FindRepositoryRoot(), "src", "squirix.server.host", "appsettings.defaults.json")
            : Path.Join(directory, "appsettings.defaults.json");
        using var settings = new ServerLoggingSettings(defaults, directory, "Production");
        var output = new List<string>();
        var services = new NodeServices();
        _ = services.Own<IServerLoggerFactory>(_ => new ServerLoggerFactory(settings, output.Add));
        await using var app = ServerApplication.Build(services);

        await app.StartAsync(cancellationToken);
        var logger = app.Services.Require<IServerLoggerFactory>().CreateLogger(category);
        var eventId = new ServerLogEventId(1);
        logger.Log(ServerLogLevel.Information, eventId, "information", null, static (message, _) => message);
        logger.Log(ServerLogLevel.Warning, eventId, "warning", null, static (message, _) => message);
        logger.Log(ServerLogLevel.Error, eventId, "error", null, static (message, _) => message);
        logger.Log(ServerLogLevel.Critical, eventId, "critical", null, static (message, _) => message);
        await app.StopAsync(cancellationToken);

        _ = await Assert.That(output.Count).IsEqualTo(3);
        _ = await Assert.That(output[0]).IsEqualTo($"Warning: {category}[1] warning");
        _ = await Assert.That(output[1]).IsEqualTo($"Error: {category}[1] error");
        _ = await Assert.That(output[2]).IsEqualTo($"Critical: {category}[1] critical");
    }

    /// <summary>Opening and closing the default disabled request scope allocates no managed memory.</summary>
    [Test]
    [Explicit]
    public async Task DisabledRequestScopeAllocatesNothing()
    {
        const int iterations = 1_000;
        using var directory = new TempDirectory("squirix-scope-allocation");
        using var settings = new ServerLoggingSettings(Path.Join(directory, "defaults.json"), directory, "Production");
        using IServerLoggerFactory factory = new ServerLoggerFactory(settings, static _ => { });
        var correlation = new ServerCallCorrelation(factory.CreateLogger<ServerCallCorrelation>(), "node-a");
        ExerciseScope(correlation, iterations);

        var before = GC.GetAllocatedBytesForCurrentThread();
        ExerciseScope(correlation, iterations);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        _ = await Assert.That(allocated).IsEqualTo(0L);
    }

    /// <summary>The selected JSON formatter writes one parseable event with the original exception.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JsonFormatterPreservesDiskFailureEvent(CancellationToken cancellationToken)
    {
        const string category = "Squirix.Server.Node.Services.ReplicaGroupCommitter";
        using var directory = new TempDirectory("squirix-console");
        var settings = Path.Join(directory, "appsettings.json");
        await File.WriteAllTextAsync(settings, """{"Logging":{"Console":{"FormatterName":"json","FormatterOptions":{"IncludeScopes":true}}}}""", cancellationToken);
        using var configuration = new ServerLoggingSettings(Path.Join(directory, "defaults.json"), directory, "Production");
        var output = new List<string>();
        using var factory = new ServerLoggerFactory(configuration, output.Add);
        var cause = new IOException("No space left on device\n/data/replication/group.log.");

        var logger = factory.CreateLogger(category);
        var scope = Correlation.CreateScopeState(null, "node-a", "/cache/SetEntry");
        ReplicaCommitLog.ReplicaCommitOutcomeUnknown(logger, cause, scope);
        ReplicaCommitLog.ReplicaTailOfOlderTerm(logger, 41, 12);

        _ = await Assert.That(output.Count).IsEqualTo(2);
        using var document = JsonDocument.Parse(output[0]);
        _ = await Assert.That(document.RootElement.GetProperty("EventId").GetInt32()).IsEqualTo(4006);
        _ = await Assert.That(document.RootElement.GetProperty("Category").GetString()).IsEqualTo(category);
        _ = await Assert.That(document.RootElement.GetProperty("Exception").GetString()).IsEqualTo(cause.ToString());
        _ = await Assert.That(document.RootElement.GetProperty("Scopes")[0].GetProperty("node_id").GetString()).IsEqualTo("node-a");
        using var tail = JsonDocument.Parse(output[1]);
        var state = tail.RootElement.GetProperty("State");
        _ = await Assert.That(state.GetProperty("LastIndex").GetUInt64()).IsEqualTo(41UL);
        _ = await Assert.That(state.GetProperty("Term").GetUInt64()).IsEqualTo(12UL);
    }

    /// <summary>Successful RPCs only appear at trace level while unsuccessful results still appear at debug level.</summary>
    /// <param name="level">The configured minimum log level.</param>
    /// <param name="expectedCount">The expected number of RPC result messages.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("Debug", 1)]
    [Arguments("Trace", 2)]
    public async Task SuccessfulRpcResultsRequireTrace(string level, int expectedCount, CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("squirix-rpc-result-logging");
        var settingsPath = Path.Join(directory, "appsettings.json");
        await File.WriteAllTextAsync(settingsPath, $$$$"""{"Logging":{"LogLevel":{"Default":"{{{{level}}}}"}}}""", cancellationToken);
        using var settings = new ServerLoggingSettings(Path.Join(directory, "defaults.json"), directory, "Production");
        var output = new List<string>();
        using IServerLoggerFactory factory = new ServerLoggerFactory(settings, output.Add);
        var correlation = new ServerCallCorrelation(factory.CreateLogger<ServerCallCorrelation>(), "node-a");
        var scope = Correlation.CreateScopeState(null, "node-a", "/cache/GetValue");

        correlation.LogResult(scope, FrameStatus.Ok);
        correlation.LogResult(scope, FrameStatus.Unavailable);

        _ = await Assert.That(output.Count).IsEqualTo(expectedCount);
        _ = await Assert.That(output[^1]).EndsWith("[3099] Server RPC completed with Unavailable.");
        if (expectedCount == 2)
            _ = await Assert.That(output[0]).EndsWith("[3099] Server RPC completed with Ok.");
    }

    private static void ExerciseScope(ServerCallCorrelation correlation, int iterations)
    {
        for (var iteration = 0; iteration < iterations; iteration++)
            correlation.LogResult(correlation.CreateLogScope("/cache/GetValue", null), default);
    }
}

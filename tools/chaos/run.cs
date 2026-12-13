#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property RootNamespace=Squirix.Tools
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ../internal/shared/ToolCommand.cs
#:include ../internal/shared/ToolJson.cs
#:include ChaosCluster.cs
#:include ChaosClusterSetup.cs
#:include ChaosClusterFaults.cs
#:include ChaosEvidence.cs
#:include ChaosOptions.cs
#:include ChaosSchedule.cs
#:include ChaosSession.cs

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

try
{
    if (args.Length == 1 && string.Equals(args[0], "--ci-seed", StringComparison.Ordinal))
    {
        var id = RequireEnvironment("GITHUB_RUN_ID");
        var replicas = RequireEnvironment("CHAOS_REPLICAS");
        var seed = Environment.GetEnvironmentVariable("SQUIRIX_FAULT_SEED");
        var value = string.IsNullOrEmpty(seed)
            ? BinaryPrimitives.ReadUInt32BigEndian(SHA256.HashData(Encoding.UTF8.GetBytes($"{id}:{replicas}"))) & 0x7fffffffU
            : BigInteger.Parse(seed, CultureInfo.InvariantCulture);
        await Console.Out.WriteLineAsync(value.ToString(CultureInfo.InvariantCulture).AsMemory(), CancellationToken.None).ConfigureAwait(false);
        return 0;
    }

    var options = ParseOptions(args);
    if (!ChaosSchedule.IsLeaderExit(options.Scenario) && !OperatingSystem.IsLinux())
        throw new PlatformNotSupportedException("Linux is required for network namespaces and bounded ext4 disks.");

    await Console.Out.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"seed={options.Seed} RF={options.Replicas}").AsMemory(), CancellationToken.None).ConfigureAwait(false);
    using var stop = new CancellationTokenSource();
    Task? cancellation = null;
    using var terminate = OperatingSystem.IsWindows()
        ? null
        : PosixSignalRegistration.Create(
            PosixSignal.SIGTERM,
            context =>
            {
                context.Cancel = true;
                cancellation = stop.CancelAsync();
            });
    ConsoleCancelEventHandler interrupt = (_, signal) =>
    {
        signal.Cancel = true;
        cancellation = stop.CancelAsync();
    };
    Console.CancelKeyPress += interrupt;
    try
    {
        var cluster = new ChaosCluster(options, ToolCommand.RunAsync);
        await cluster.RunAsync(stop.Token).ConfigureAwait(false);
    }
    finally
    {
        Console.CancelKeyPress -= interrupt;
        if (cancellation != null)
            await cancellation.ConfigureAwait(false);
    }

    return 0;
}
catch (Exception error) when (error is IOException or InvalidOperationException or ArgumentException or FormatException
    or TimeoutException or OperationCanceledException or PlatformNotSupportedException or System.ComponentModel.Win32Exception or System.Text.Json.JsonException)
{
    await Console.Error.WriteLineAsync(error.Message.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return error is ArgumentException or FormatException or PlatformNotSupportedException ? 2 : 1;
}

static string RequireEnvironment(string name)
{
    return Environment.GetEnvironmentVariable(name) ?? Missing(name);
}

static string Missing(string name)
{
    throw new ArgumentException($"Missing {name}.", name);
}

static ChaosOptions ParseOptions(string[] args)
{
    if ((args.Length % 2) != 0)
        throw new ArgumentException("Expected name/value option pairs.", nameof(args));

    var options = new Dictionary<string, string>(StringComparer.Ordinal);
    for (var index = 0; index < args.Length; index += 2)
    {
        options[args[index]] = args[index] switch
        {
            "--replicas" or "--image" or "--output" or "--commit" or "--seed" or "--fault-seconds" or "--scenario" => args[index + 1],
            _ => throw new ArgumentException($"Unknown option {args[index]}.", nameof(args)),
        };
    }

    var replicas = int.Parse(options.GetValueOrDefault("--replicas") ?? Missing("--replicas"), CultureInfo.InvariantCulture);
    if (replicas is not (3 or 5))
        throw new ArgumentException("--replicas must be 3 or 5.", nameof(args));

    var scenario = options.GetValueOrDefault("--scenario", "chaos");
    switch (scenario)
    {
        case "chaos" or "leader-exit" or "leader-dns-loss" or "disk-recovery":
            break;
        default:
            throw new ArgumentException($"Unknown scenario {scenario}.", nameof(args));
    }

    var faultSeconds = int.Parse(options.GetValueOrDefault("--fault-seconds", "15"), CultureInfo.InvariantCulture);
    if (faultSeconds < 10)
        throw new ArgumentException("Faults must last at least ten seconds to cover leader expiry.", nameof(args));

    var seed = options.GetValueOrDefault("--seed") ?? Environment.GetEnvironmentVariable("SQUIRIX_FAULT_SEED");
    return new ChaosOptions(
        replicas,
        options.GetValueOrDefault("--image", "squirix-chaos:local"),
        Path.GetFullPath(options.GetValueOrDefault("--output") ?? Missing("--output")),
        options.GetValueOrDefault("--commit") ?? Missing("--commit"),
        string.IsNullOrEmpty(seed) ? RandomNumberGenerator.GetInt32(int.MaxValue) : BigInteger.Parse(seed, CultureInfo.InvariantCulture),
        scenario,
        faultSeconds);
}

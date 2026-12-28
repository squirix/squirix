using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks the fresh-volume boundary with a populated disk from the released server.</summary>
public sealed class DynamicLegacyVolumeTests
{
    /// <summary>Both dynamic startup modes refuse an old cache before changing any of its files.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(120_000)]
    public async Task RefusesPopulatedVolume(CancellationToken token)
    {
        using var directory = new TempDirectory("legacy-volume");
        using var voter = new DynamicProcessNode("n1");
        using var second = new DynamicProcessNode("n2");
        using var third = new DynamicProcessNode("n3");
        var cluster = Guid.NewGuid();
        var manifest = Path.Join(directory, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((directory, manifest, cluster), [voter, second, third], token);
        var disk = Path.Join(directory, voter.NodeId);
        await OpenLegacyAsync(disk, true, token);
        await OpenLegacyAsync(disk, false, token);
        var original = await InspectAsync(disk, token);
        _ = await Assert.That(original.Count).IsGreaterThan(0);

        foreach (var join in new[] { false, true })
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(LaunchAsync(join), TimeSpan.FromSeconds(30), TimeProvider.System, token);
            _ = await Assert.That(failure.Message).Contains("Configure a new data directory", StringComparison.Ordinal);
            var after = await InspectAsync(disk, token);
            _ = await Assert.That(after.Count).IsEqualTo(original.Count);
            foreach (var entry in original)
                _ = await Assert.That(after[entry.Key]).IsEqualTo(entry.Value);
        }

        return;

        async Task LaunchAsync(bool join)
        {
            await using var unexpected = join ? await voter.JoinAsync(directory, cluster, second, 3, token) : await voter.StartAsync(directory, cluster, manifest, 3, token);
        }
    }

    private static async Task<Dictionary<string, string>> InspectAsync(string root, CancellationToken token)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories))
        {
            await using var stream = File.OpenRead(file);
            result.Add(Path.GetRelativePath(root, file), Convert.ToHexString(await SHA256.HashDataAsync(stream, token)));
        }

        return result;
    }

    private static async Task OpenLegacyAsync(string disk, bool populate, CancellationToken token)
    {
        var host = Environment.GetEnvironmentVariable("SQUIRIX_LEGACY_SERVER_HOST");
        if (string.IsNullOrWhiteSpace(host))
            throw new InvalidOperationException("Set SQUIRIX_LEGACY_SERVER_HOST to the released 0.2.0 host assembly.");
        using var port = ProcessPortReservation.Reserve();
        var tls = DynamicProcessTls.CreateClientOptions();
        await using var server = await ServerProcess.StartAsync(
            false,
            token,
            async (start, stopping) =>
            {
                var certificate = Path.Join(start.WorkingDirectory, "localhost.pfx");
                await DynamicProcessTls.WriteCertificateAsync(certificate, stopping);
                start.Environment["SQUIRIX_TLS_CERTIFICATE_PATH"] = certificate;
                start.ArgumentList.Add("--persist");
                start.ArgumentList.Add("--data-dir");
                start.ArgumentList.Add(disk);
                start.Environment["SQUIRIX_RESP_ENABLED"] = "true";
                start.Environment["SQUIRIX_RESP_PORT"] = port.Uri.Port.ToString(CultureInfo.InvariantCulture);
                port.ReleaseForStart();
            },
            tls: tls,
            hostPath: host);
        var options = new ConfigurationOptions
        {
            EndPoints = { { IPAddress.Loopback, port.Uri.Port } },
            Ssl = true,
            SslHost = server.Uri.Host,
            Protocol = RedisProtocol.Resp2,
        };
        if (tls.RemoteCertificateValidationCallback is { } validate)
            options.CertificateValidation += validate;

        await using var connection = await ConnectionMultiplexer.ConnectAsync(options).WaitAsync(token);
        var database = connection.GetDatabase();
        if (populate)
            _ = await Assert.That(await database.StringSetAsync("legacy-key", "before-upgrade")).IsTrue();
        _ = await Assert.That(await database.StringGetAsync("legacy-key")).IsEqualTo((RedisValue)"before-upgrade");
    }
}

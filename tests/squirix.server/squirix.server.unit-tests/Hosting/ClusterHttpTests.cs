using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Networking.Management;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Request bounds, identity decoding and per-listener continuations.</summary>
public sealed class ClusterHttpTests
{
    /// <summary>Checks strict UTF-8 percent decoding and rejection of ambiguous parameters.</summary>
    [Test]
    public async Task DecodesIdentityOnce()
    {
        var tokens = new ClusterPageTokens();
        var query = ClusterHttpQuery.Parse("node", "nodeId=rack%2F%2B%23%25%3F%C3%A9%252F", tokens);
        _ = await Assert.That(query!.NodeId).IsEqualTo("rack/+#%?é%2F");
        foreach (var raw in new[] { "nodeId=x&nodeId=y", "nodeId=%FF", "nodeId=%C3", "nodeId=%", "nodeId=a+b", "nodeId=%00", "nodeId=x&unused=1" })
            _ = await Assert.That(ClusterHttpQuery.Parse("node", raw, tokens)).IsNull();

        _ = await Assert.That(ClusterHttpQuery.Parse("nodes", "consistency=other", tokens)).IsNull();
        _ = await Assert.That(ClusterHttpQuery.Parse("nodes", "expectedCatalogRevision=18446744073709551616", tokens)).IsNull();
    }

    /// <summary>Reconnect inputs may agree but cannot silently override one another.</summary>
    [Test]
    public async Task ValidatesEventPosition()
    {
        _ = await Assert.That(ClusterHttpQuery.ParseEvents(null, "a", out _)!.Cursor).IsEqualTo("a");
        _ = await Assert.That(ClusterHttpQuery.ParseEvents("cursor=a", "a", out _)!.Cursor).IsEqualTo("a");
        _ = await Assert.That(ClusterHttpQuery.ParseEvents("cursor=a", "b", out _)).IsNull();
        _ = await Assert.That(ClusterHttpQuery.ParseEvents("cursor=a&cursor=a", null, out _)).IsNull();
        _ = await Assert.That(ClusterHttpQuery.ParseEvents("cursor=a&unused=x", null, out _)).IsNull();
        _ = await Assert.That(ClusterHttpQuery.ParseEvents(null, null, out _)).IsNull();
    }

    /// <summary>Only the issuing listener can resume its own unmodified cursor.</summary>
    [Test]
    public async Task BindsContinuationToListener()
    {
        var tokens = new ClusterPageTokens();
        var query = new PageQuery { RequireCatalogQuorum = true, OwnerGroupId = Guid.NewGuid() };
        var cursor = new ContinuationToken(Guid.NewGuid(), ulong.MaxValue, ClusterCollection.Ranges, query, 501);
        var encoded = tokens.Encode(cursor);
        var decoded = tokens.Decode(encoded)!;
        _ = await Assert.That(decoded.Revision).IsEqualTo(cursor.Revision);
        _ = await Assert.That(decoded.ClusterId).IsEqualTo(cursor.ClusterId);
        _ = await Assert.That(decoded.OwnerGroupId).IsEqualTo(cursor.OwnerGroupId);
        _ = await Assert.That(decoded.Confirmed).IsTrue();
        _ = await Assert.That(decoded.Position).IsEqualTo(501);
        _ = await Assert.That(new ClusterPageTokens().Decode(encoded)).IsNull();
        var changed = (encoded[0] == 'A' ? "B" : "A") + encoded[1..];
        _ = await Assert.That(tokens.Decode(changed)).IsNull();
    }

    /// <summary>Administration needs explicit credentials on an HTTPS listener.</summary>
    [Test]
    public async Task RequiresHttpsForCommands()
    {
        var source = new SquirixServerOptions { AuthorizeClusterCommand = static (_, _, _, _) => ValueTask.FromResult(CommandGrant.Forbidden) };
        var target = new SquirixServerOptions();
        Configurator.CopyOptions(source, target);
        _ = await Assert.That(ReferenceEquals(source.AuthorizeClusterCommand, target.AuthorizeClusterCommand)).IsTrue();
        var registrations = new TestServiceCollection();
        _ = registrations.AddSingleton(target.AuthorizeClusterCommand!);
        await using var services = registrations.BuildServiceProvider();
        var rejected = false;
        try
        {
            _ = ClusterHttpCommands.Create(services, new Uri("http://localhost:5000"));
        }
        catch (InvalidOperationException error)
        {
            rejected = error.Message.Contains("HTTPS", StringComparison.Ordinal);
        }

        _ = await Assert.That(rejected).IsTrue();
    }

    /// <summary>Accepts one bounded JSON frame, including a body split across reads.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RequiresSingleFrame(System.Threading.CancellationToken token)
    {
        const string start = "POST /cluster/v1/groups HTTP/1.1\r\nContent-Type: application/json";
        const string headers = start + "\r\nContent-Length: 2";
        var command = new NativeClusterCommand("POST", "/cluster/v1/groups", null, headers, new byte[] { "{"u8[0] });
        _ = await Assert.That(command.Validate(out var length)).IsEqualTo(0);
        var bytes = new byte[length];
        await using var stream = new MemoryStream(["}"u8[0]]);
        await command.ReadBodyAsync(stream, bytes, token);
        _ = await Assert.That(bytes.AsSpan().SequenceEqual("{}"u8)).IsTrue();
        foreach (var invalid in new[]
        {
            start,
            start + "\r\nContent-Length: -1",
            start + "\r\nContent-Length: 0",
            headers + "\r\nContent-Length: 2",
            headers + "\r\nTransfer-Encoding: chunked",
            headers + "\r\nContent-Type: application/json",
            headers + "\r\nExpect: 100-continue",
        })
        {
            var malformed = command with { Headers = invalid };
            _ = await Assert.That(malformed.Validate(out _)).IsEqualTo(400);
        }

        var encoded = command with { Headers = headers + "\r\nContent-Encoding: gzip" };
        _ = await Assert.That(encoded.Validate(out _)).IsEqualTo(415);
        var excess = command with { Prefix = new byte[3] };
        _ = await Assert.That(excess.Validate(out _)).IsEqualTo(400);
    }

    /// <summary>Streaming cannot be enabled without explicit read authorization.</summary>
    [Test]
    public async Task RequiresEventAuthorization()
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var error = NodeExceptionAssert.For<InvalidOperationException>().Throws(
            services,
            static provider => _ = ClusterHttpReads.Create(provider, new Uri("https://localhost:5000"), true));
        _ = await Assert.That(error.Message).Contains("read authorizer");
    }

    /// <summary>Checks the opt-in survives a programmatic copy and cannot enable plaintext reads.</summary>
    [Test]
    public async Task RequiresHttps()
    {
        var source = new SquirixServerOptions { EnableClusterEvents = true, AuthorizeClusterRead = static (_, _, _) => ValueTask.FromResult(ReadAccess.Read) };
        var target = new SquirixServerOptions();
        Configurator.CopyOptions(source, target);
        _ = await Assert.That(target.EnableClusterEvents).IsTrue();
        _ = await Assert.That(ReferenceEquals(source.AuthorizeClusterRead, target.AuthorizeClusterRead)).IsTrue();
        var registrations = new TestServiceCollection();
        _ = registrations.AddSingleton(target.AuthorizeClusterRead!);
        await using var services = registrations.BuildServiceProvider();
        var rejected = false;
        try
        {
            _ = ClusterHttpReads.Create(services, new Uri("http://localhost:5000"));
        }
        catch (InvalidOperationException error)
        {
            rejected = error.Message.Contains("HTTPS", StringComparison.Ordinal);
        }

        _ = await Assert.That(rejected).IsTrue();
    }

    /// <summary>Checks the byte limit before any response is committed.</summary>
    [Test]
    public async Task BoundsJson()
    {
        var buffer = new ClusterResponseBuffer();
        _ = buffer.GetMemory(ClusterResponseBuffer.MaximumBytes);
        buffer.Advance(ClusterResponseBuffer.MaximumBytes);
        _ = await Assert.That(buffer.Body.Length).IsEqualTo(ClusterResponseBuffer.MaximumBytes);
        var rejected = false;
        try
        {
            buffer.Advance(1);
        }
        catch (InvalidDataException error)
        {
            rejected = error.Message.Contains("response limit", StringComparison.Ordinal);
        }

        _ = await Assert.That(rejected).IsTrue();
    }
}

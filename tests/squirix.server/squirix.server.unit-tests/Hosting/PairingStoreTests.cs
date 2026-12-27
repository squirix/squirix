using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Networking.Management;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks persisted single-use monitoring grants in disposable private storage.</summary>
[Immutable]
public sealed class PairingStoreTests
{
    /// <summary>Two separate store instances cannot both redeem one ticket.</summary>
    [Test]
    public async Task ConcurrentRedemptionHasOneWinner()
    {
        if (OperatingSystem.IsWindows())
            return;
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        _ = Directory.CreateDirectory(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        try
        {
            var store = new PairingStore(path, "https://localhost:7443", TimeProvider.System);
            var other = new PairingStore(path, "https://localhost:7443", TimeProvider.System);
            var ticket = store.Issue().Split('=')[1];
            using var start = new Barrier(2);
            var first = Task.Factory.StartNew(() => RedeemTogether(store, ticket, start), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            var second = Task.Factory.StartNew(() => RedeemTogether(other, ticket, start), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            var results = await Task.WhenAll(first, second);
            var winners = 0;
            foreach (var result in results)
            {
                if (result != null)
                    winners++;
            }

            _ = await Assert.That(winners).IsEqualTo(1);
            _ = await Assert.That(store.List().Length).IsEqualTo(1);
            _ = await Assert.That(store.Redeem(ticket)).IsNull();
        }
        finally
        {
            Directory.Delete(path, true);
        }
    }

    /// <summary>The exact five-minute boundary expires the ticket without creating a grant.</summary>
    [Test]
    public async Task ExpirationDoesNotCreateGrant()
    {
        if (OperatingSystem.IsWindows())
            return;
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        _ = Directory.CreateDirectory(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        try
        {
            var clock = new TestClock();
            var store = new PairingStore(path, "https://localhost:7443", clock);
            var ticket = store.Issue().Split('=')[1];
            clock.Advance();
            _ = await Assert.That(store.Redeem(ticket)).IsNull();
            _ = await Assert.That(store.List().Length).IsEqualTo(0);
        }
        finally
        {
            Directory.Delete(path, true);
        }
    }

    /// <summary>Replacement invalidates the old ticket and revocation survives a new store instance.</summary>
    [Test]
    public async Task ReplacementReplayAndRevocationPersist()
    {
        if (OperatingSystem.IsWindows())
            return;
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        _ = Directory.CreateDirectory(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        try
        {
            var store = new PairingStore(path, "https://localhost:7443", TimeProvider.System);
            var first = store.Issue().Split('=')[1];
            var ticket = store.Issue().Split('=')[1];
            _ = await Assert.That(store.Redeem(first)).IsNull();
            var key = store.Redeem(ticket)!;
            _ = await Assert.That(PairingStore.IsSecret(key)).IsTrue();
            _ = await Assert.That(string.Equals(key, ticket, StringComparison.Ordinal)).IsFalse();
            var restarted = new PairingStore(path, "https://localhost:7443", TimeProvider.System);
            _ = await Assert.That(restarted.Redeem(ticket)).IsNull();
            _ = await Assert.That(restarted.Authenticate(key)).IsTrue();
            _ = await Assert.That((await File.ReadAllTextAsync(Path.Join(path, "pairing.state"), CancellationToken.None)).Contains(key, StringComparison.Ordinal)).IsFalse();
            var otherKey = restarted.Redeem(restarted.Issue().Split('=')[1])!;
            using (var unused = File.OpenHandle(Path.Join(path, "pairing.lock")))
            {
                _ = await Assert.That(store.Authenticate(key)).IsTrue();
                _ = await Assert.That(restarted.List().Length).IsEqualTo(2);
            }

            _ = await Assert.That(restarted.Revoke(restarted.List()[0])).IsTrue();
            _ = await Assert.That(store.Authenticate(key)).IsFalse();
            _ = await Assert.That(store.Authenticate(otherKey)).IsTrue();
        }
        finally
        {
            Directory.Delete(path, true);
        }
    }

    private static string? RedeemTogether(PairingStore store, string ticket, Barrier start)
    {
        _ = start.SignalAndWait(TimeSpan.FromSeconds(10), CancellationToken.None);
        try
        {
            return store.Redeem(ticket);
        }
        catch (IOException)
        {
            return null;
        }
    }

    private sealed class TestClock : TimeProvider
    {
        private DateTimeOffset _now = DateTimeOffset.UnixEpoch;

        public override DateTimeOffset GetUtcNow() => _now;

        internal void Advance() => _now = _now.AddSeconds(300);
    }
}

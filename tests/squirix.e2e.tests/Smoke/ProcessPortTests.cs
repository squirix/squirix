using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Smoke;

/// <summary>Checks socket ownership and cleanup independently of server-library test infrastructure.</summary>
[Property("Suite", "Smoke")]
public sealed class ProcessPortTests
{
    /// <summary>Repeated configuration failures return their socket and claim instead of exhausting the range.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedConfigurationReturnsReservations(CancellationToken cancellationToken)
    {
        var failures = 0;
        for (var index = 0; index < 800; index++)
        {
            try
            {
                await using var server = await ServerProcess.StartAsync(false, cancellationToken, FailConfigurationAsync);
            }
            catch (IOException exception) when (string.Equals(exception.Message, "Configuration refused.", StringComparison.Ordinal))
            {
                failures++;
            }
        }

        _ = await Assert.That(failures).IsEqualTo(800);
    }

    /// <summary>A restartable node keeps its address even if the child fails before binding.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The failing configuration unexpectedly started a process.</exception>
    [Test]
    public async Task FailedStartKeepsCallerPort(CancellationToken cancellationToken)
    {
        using var port = ProcessPortReservation.Reserve();
        try
        {
            await using var unexpected = await ServerProcess.StartAsync(false, cancellationToken, FailConfigurationAsync, port);
            throw new InvalidOperationException("Configuration was expected to fail.");
        }
        catch (IOException exception) when (string.Equals(exception.Message, "Configuration refused.", StringComparison.Ordinal))
        {
            _ = await Assert.That(CanBind(port.Uri.Port)).IsFalse();
        }
    }

    /// <summary>A peer cannot connect to a placeholder before the real child binds its localhost endpoints.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task LocalhostClaimDoesNotAcceptEarlyPeers(CancellationToken cancellationToken)
    {
        using var reservation = ProcessPortReservation.Reserve();
        var port = reservation.Uri.Port;
        _ = await Assert.That(CanBind(port)).IsFalse();
        if (Socket.OSSupportsIPv6)
            _ = await Assert.That(CanBind(port, IPAddress.IPv6Loopback)).IsFalse();

        // On Windows the probe tests exclusive binding, which is deliberately held until startup.
        if (!OperatingSystem.IsWindows())
            await reservation.AssertNoListenerAsync(cancellationToken);

        reservation.ReleaseForStart();
        _ = await Assert.That(CanBind(port)).IsTrue();
        if (Socket.OSSupportsIPv6)
            _ = await Assert.That(CanBind(port, IPAddress.IPv6Loopback)).IsTrue();
    }

    /// <summary>Disposing a child closes its listener but only the node may return the port to the pool.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ProcessExitKeepsCallerPortUntilRestart(CancellationToken cancellationToken)
    {
        using var port = ProcessPortReservation.Reserve();
        await using (var first = await ServerProcess.StartAsync(false, cancellationToken, clientPort: port))
            _ = await Assert.That(first.Uri).IsEqualTo(port.Uri);

        for (var index = 0; index < 800; index++)
        {
            using var next = ProcessPortReservation.Reserve();
            _ = await Assert.That(next.Uri.Port).IsNotEqualTo(port.Uri.Port);
        }

        await using var restarted = await ServerProcess.StartAsync(false, cancellationToken, clientPort: port);
        _ = await Assert.That(restarted.Uri).IsEqualTo(port.Uri);
    }

    /// <summary>The port number stays claimed after its socket closes, even when the allocator wraps its range.</summary>
    [Test]
    public async Task ReleasedSocketKeepsPortReserved()
    {
        using var original = ProcessPortReservation.Reserve();
        original.ReleaseForStart();

        for (var index = 0; index < 800; index++)
        {
            using var next = ProcessPortReservation.Reserve();
            _ = await Assert.That(next.Uri.Port).IsNotEqualTo(original.Uri.Port);
        }
    }

    /// <summary>A reservation holds its socket until the handoff, and disposal closes an unused hold.</summary>
    [Test]
    public async Task ReservationHoldsSocketUntilHandoff()
    {
        using var reservation = ProcessPortReservation.Reserve();
        _ = await Assert.That(CanBind(reservation.Uri.Port)).IsFalse();

        reservation.ReleaseForStart();

        _ = await Assert.That(CanBind(reservation.Uri.Port)).IsTrue();
        using var unused = ProcessPortReservation.Reserve();
        var unusedPort = unused.Uri.Port;
        unused.Dispose();
        unused.Dispose();
        unused.ReleaseForStart();
        _ = await Assert.That(CanBind(unusedPort)).IsTrue();
    }

    /// <summary>A live sibling must not retain either socket of the next node's reservation.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task SiblingDoesNotRetainReservedPort(CancellationToken cancellationToken)
    {
        using var next = ProcessPortReservation.Reserve();
        await using var sibling = await ServerProcess.StartAsync(false, cancellationToken);
        _ = await Assert.That(CanBind(next.Uri.Port)).IsFalse();
        next.ReleaseForStart();
        _ = await Assert.That(CanBind(next.Uri.Port)).IsTrue();
        if (Socket.OSSupportsIPv6)
            _ = await Assert.That(CanBind(next.Uri.Port, IPAddress.IPv6Loopback)).IsTrue();

        _ = await Assert.That(sibling.Uri.Port).IsNotEqualTo(next.Uri.Port);
    }

    private static bool CanBind(int port, IPAddress? address = null)
    {
        address ??= IPAddress.Loopback;
        try
        {
            using var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            socket.ExclusiveAddressUse = true;
            socket.Bind(new IPEndPoint(address, port));
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private static Task FailConfigurationAsync(ProcessStartInfo start, CancellationToken cancellationToken) => Task.FromException(new IOException("Configuration refused."));
}

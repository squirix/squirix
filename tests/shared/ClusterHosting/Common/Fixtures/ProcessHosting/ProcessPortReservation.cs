using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Networking;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Reserves a smoke-process port until shutdown, holding its socket until process startup.</summary>
internal sealed class ProcessPortReservation : IDisposable
{
    /// <summary>Separates macOS child launches from socket creation during reservation and release probes.</summary>
    /// <remarks>Keep readiness waits outside the lock so voters can start together.</remarks>
    private static readonly Lock LaunchGate = new();
    private HeldPort? _port;

    private ProcessPortReservation(HeldPort port)
    {
        _port = port;
        Uri = port.HttpUri;
    }

    /// <summary>Gets the reserved server endpoint.</summary>
    internal Uri Uri { get; }

    /// <inheritdoc />
    public void Dispose() => Interlocked.Exchange(ref _port, null)?.Return();

    /// <summary>Claims a port from this process's exclusive smoke-test slice and holds it bound while configuration is prepared.</summary>
    /// <returns>The reservation, which must outlive the server process.</returns>
    internal static ProcessPortReservation Reserve()
    {
        if (!OperatingSystem.IsMacOS())
            return ReserveCore();

        lock (LaunchGate)
            return ReserveCore();
    }

    internal static Process? StartChild(ProcessStartInfo start)
    {
        if (!OperatingSystem.IsMacOS())
            return Process.Start(start);

        lock (LaunchGate)
            return Process.Start(start);
    }

    /// <summary>Checks that the reserved endpoint refuses connections before the child starts.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    /// <returns>A task that completes after the connection is refused.</returns>
    internal Task AssertNoListenerAsync(CancellationToken cancellationToken) => PortListenerProbe.AssertNoListenerAsync(Uri.Port, cancellationToken);

    /// <summary>Closes the socket immediately before starting the child, retaining the in-process reservation and process-wide slice claim.</summary>
    internal void ReleaseForStart()
    {
        if (!OperatingSystem.IsMacOS())
        {
            _port?.Dispose();
            return;
        }

        lock (LaunchGate)
            _port?.Dispose();
    }

    private static ProcessPortReservation ReserveCore() => new(ListenPortPool.SmokeTests.HoldLocalhostPort());
}

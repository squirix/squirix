using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;

namespace Squirix.Server.TestKit.Networking;

/// <summary>
/// Port allocator with process-wide synchronization and bind probes to reduce collisions.
/// Note: still TOCTOU across processes; use different ranges per process to avoid conflicts.
/// </summary>
public sealed class PortAllocator : IDisposable
{
    private const int ReleaseSettlePollMilliseconds = 10;

    /// <summary>How long a release waits for the closed hold's port to become bindable before it gives up and lets the real bind report the failure.</summary>
    private static readonly TimeSpan DefaultReleaseSettleTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Process-wide reservation to avoid duplicates between allocators inside one process.</summary>
    private static readonly ConcurrentDictionary<int, byte> Reserved = new();

    /// <summary>Ports this allocator currently reserves in <see cref="Reserved" />; entries are removed wherever the reservation is dropped, so no stale data survives failed attempts.</summary>
    private readonly ConcurrentDictionary<int, byte> _allocatedPorts = new();

    private readonly ConcurrentDictionary<int, IDisposable> _heldPorts = new();
    private readonly Func<int, bool> _isBindable;
    private readonly int _rangeSize;
    private readonly TimeSpan _releaseSettleTimeout;
    private readonly int _start;
    private int _disposed;

    /// <summary>Rolling cursor.</summary>
    private int _next;

    /// <summary>Initializes a new instance of the <see cref="PortAllocator" /> class.</summary>
    /// <param name="startPort">Inclusive lower bound of the port range (1–65,535).</param>
    /// <param name="endPortInclusive">Inclusive upper bound of the port range (1–65,535).</param>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if either <paramref name="startPort" /> or <paramref name="endPortInclusive" /> is outside 1–65,535.</exception>
    /// <exception cref="ArgumentException">Thrown if <paramref name="endPortInclusive" /> is less than <paramref name="startPort" />.</exception>
    /// <remarks>
    /// The allocator will hand out ports within <c language="csharp">[startPort, endPortInclusive]</c> on later allocation calls.
    /// This constructor only validates numeric bounds; it does not probe the OS for port availability.
    /// </remarks>
    public PortAllocator(int startPort, int endPortInclusive)
        : this(startPort, endPortInclusive, IsBindable, DefaultReleaseSettleTimeout)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="PortAllocator" /> class with an explicit release check.</summary>
    /// <param name="startPort">Inclusive lower bound of the port range (1–65,535).</param>
    /// <param name="endPortInclusive">Inclusive upper bound of the port range (1–65,535).</param>
    /// <param name="isBindable">Tells whether a released port can be bound right now; <see cref="ReleasePort" /> polls it.</param>
    /// <param name="releaseSettleTimeout">The longest <see cref="ReleasePort" /> waits for <paramref name="isBindable" /> to report the port free.</param>
    internal PortAllocator(int startPort, int endPortInclusive, Func<int, bool> isBindable, TimeSpan releaseSettleTimeout)
    {
        ArgumentNullException.ThrowIfNull(isBindable);
        if (startPort is <= 0 or > 65535)
            throw new ArgumentOutOfRangeException(nameof(startPort));
        if (endPortInclusive is <= 0 or > 65535)
            throw new ArgumentOutOfRangeException(nameof(endPortInclusive));
        if (endPortInclusive < startPort)
            throw new ArgumentException("endPortInclusive must be >= startPort", nameof(endPortInclusive));

        _isBindable = isBindable;
        _releaseSettleTimeout = releaseSettleTimeout;
        _start = startPort;
        var endInclusive = endPortInclusive;
        _rangeSize = endInclusive - _start + 1;
        _next = _start + (CreateProcessOffset() % _rangeSize) - 1;
    }

    /// <summary>Allocates a currently free port within the allocator’s configured inclusive range.</summary>
    /// <param name="maxAttempts">
    /// The maximum number of candidate ports to try before giving up. Higher values increase the
    /// likelihood of finding a free port at the cost of additional probing. The default is 3,000.
    /// </param>
    /// <returns>The port number that appeared free at the time of probing.</returns>
    /// <exception cref="InvalidOperationException">Thrown if no free port can be reserved within the attempt budget.</exception>
    /// <remarks>
    ///     <para>
    ///     The method first reserves the candidate port within the current process (to avoid duplicate
    ///     selection by concurrent callers), then probes the OS by binding and immediately releasing the
    ///     port. If probing succeeds, the port is returned; otherwise the in-process reservation is removed
    ///     and the next candidate is tried.
    ///     </para>
    ///     <para>
    ///     This call reduces—but cannot eliminate—TOCTOU races with other processes. Use the returned port
    ///     immediately to perform your real bind. The in-process reservation only prevents duplicates within
    ///     this process; it is not a system-wide reservation.
    ///     </para>
    /// </remarks>
    /// <example>
    ///     <code language="csharp">
    /// var port = allocator.Allocate();
    /// using var listener = new TcpListener(IPAddress.Loopback, port);
    /// listener.Start();
    /// </code>
    /// </example>
    public int Allocate(int maxAttempts = 3_000)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        for (var attempt = 0; attempt < maxAttempts; attempt++)
        {
            var candidate = NextCandidate();

            // Reserve within-process first to avoid duplicates
            if (!Reserved.TryAdd(candidate, 0))
                continue;

            if (ProbeBind(candidate))
            {
                // Port appears free (bind succeeded and released)
                _ = _allocatedPorts.TryAdd(candidate, 0);
                return candidate;
            }

            // Release reservation on failure and continue
            _ = Reserved.TryRemove(candidate, out _);
        }

        throw new InvalidOperationException("Failed to allocate a free listen port.");
    }

    /// <summary>Releases a previously reserved port so the actual server can bind to it.</summary>
    /// <param name="port">The port number to release.</param>
    /// <remarks>
    /// The port is unbound, and the caller should bind it immediately to minimize the TOCTOU window.
    /// The port stays reserved in-process until <see cref="ReturnPort" /> or disposal, so the pool will not hand it
    /// out again to a later caller. Some systems (macOS) keep a just-closed listener's port busy for a moment, so the
    /// call returns only once the port can be bound again, or after a bounded wait when it stays busy (then the real
    /// bind reports the failure). A port that is not held is ignored without waiting.
    /// </remarks>
    public void ReleasePort(int port)
    {
        if (!_heldPorts.TryRemove(port, out var listener))
            return;
        listener.Dispose();
        WaitUntilBindable(port);
    }

    /// <summary>Returns a port whose user is gone to the pool, so a later reservation may hand it out again.</summary>
    /// <param name="port">The port to return; a hold on it is closed first. A port this allocator does not reserve is ignored.</param>
    /// <remarks>
    /// Reservations otherwise last until the allocator is disposed, and a test process draws every node's port from one fixed slice, so
    /// ports of finished clusters must come back or a long run exhausts the slice. A returned port is reissued only after the bind probe
    /// of a later reservation finds it free, so a listener or connection still lingering on it only makes that probe skip it.
    /// </remarks>
    public void ReturnPort(int port)
    {
        if (_heldPorts.TryRemove(port, out var listener))
            listener.Dispose();

        if (_allocatedPorts.TryRemove(port, out _))
            _ = Reserved.TryRemove(port, out _);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        foreach (var (_, listener) in _heldPorts)
            listener.Dispose();

        _heldPorts.Clear();

        foreach (var (port, _) in _allocatedPorts)
            _ = Reserved.TryRemove(port, out _);

        _allocatedPorts.Clear();
    }

    /// <summary>Determines whether the port falls inside this allocator's range.</summary>
    /// <param name="port">The port number to locate.</param>
    /// <returns><see langword="true" /> when the port belongs to this allocator's range.</returns>
    internal bool Contains(int port) => port >= _start && port - _start < _rangeSize;

    /// <summary>Reserves a single free port and holds it bound until released via <see cref="ReleasePort" />.</summary>
    /// <param name="maxAttempts">The maximum number of candidate ports to try before giving up. The default is 3,000.</param>
    /// <param name="localhost">Reserve both localhost addresses without listening while a child process prepares to start.</param>
    /// <returns>The reserved port number, bound and held open until released.</returns>
    /// <exception cref="InvalidOperationException">Thrown if no free port can be reserved within the attempt budget.</exception>
    /// <remarks>
    /// Scalar counterpart of <see cref="ReserveRange" /> for the common single-port case; avoids the
    /// temporary arrays that <see cref="ReserveRange" /> allocates.
    /// </remarks>
    internal int ReserveOne(int maxAttempts = 3_000, bool localhost = false)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        for (var attempt = 0; attempt < maxAttempts; attempt++)
        {
            var port = ResolveWithinRange(NextCandidate());
            if (!Reserved.TryAdd(port, 0))
                continue;

            try
            {
                _heldPorts[port] = localhost ? new LocalhostHold(port) : BindPort(port);
                _ = _allocatedPorts.TryAdd(port, 0);
                return port;
            }
            catch (SocketException)
            {
                _ = Reserved.TryRemove(port, out _);
            }
        }

        throw new InvalidOperationException("Failed to reserve a free listen port.");
    }

    /// <summary>
    /// Reserves a contiguous range of <paramref name="count" /> free ports and holds them all bound
    /// simultaneously so the pool does not hand the same port to overlapping callers.
    /// </summary>
    /// <param name="count">Number of consecutive free ports to reserve.</param>
    /// <param name="maxAttempts">The maximum number of candidate starting ports to try before giving up. The default is 3,000.</param>
    /// <returns>The reserved port numbers, all bound and held open until released via <see cref="ReleasePort" />.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown if <paramref name="count" /> is less than 1.</exception>
    /// <exception cref="InvalidOperationException">Thrown if no contiguous range of <paramref name="count" /> free ports can be found within the attempt budget.</exception>
    /// <remarks>
    /// Each port in the returned range stays bound (with exclusive address use) and marked as an in-process
    /// reservation until the caller releases it via <see cref="ReleasePort" />, so the pool will not hand any of
    /// these ports to another caller. A released port stays reserved in-process; the caller should bind it
    /// quickly, because an unrelated third-party process could still grab it in the brief gap before the real bind.
    /// </remarks>
    internal int[] ReserveRange(int count, int maxAttempts = 3_000)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        int[]? ports = null;
        for (var attempt = 0; attempt < maxAttempts; attempt++)
        {
            var candidate = NextCandidate();
            if (!FitsInRange(candidate, count))
                continue;

            ports ??= new int[count];
            if (TryReserve(ResolveWithinRange(candidate), ports))
                return ports;
        }

        throw new InvalidOperationException($"Failed to reserve a contiguous range of {count} free listen ports.");
    }

    /// <summary>Attempts to bind and hold a specific port that was previously allocated from this allocator's range.</summary>
    /// <param name="port">The port number to hold.</param>
    /// <returns><see langword="true" /> when the port is held bound (including when it was already held); <see langword="false" /> when it is out of range or currently unbindable.</returns>
    /// <remarks>
    /// Used to reacquire a live hold for a previously released port (for example, a restarted node's
    /// internal mTLS port) while preserving its assigned number. The in-process reservation is kept,
    /// so the pool still never reissues the port to another caller.
    /// </remarks>
    internal bool TryHoldSpecific(int port)
    {
        if (!Contains(port))
            return false;
        if (_heldPorts.ContainsKey(port))
            return true;

        var addedReservation = Reserved.TryAdd(port, 0);
        try
        {
            _heldPorts[port] = BindPort(port);
            _ = _allocatedPorts.TryAdd(port, 0);
            return true;
        }
        catch (SocketException)
        {
            if (!addedReservation)
                return false;
            _ = Reserved.TryRemove(port, out _);
            _ = _allocatedPorts.TryRemove(port, out _);
            return false;
        }
    }

    private static TcpListener BindPort(int port)
    {
        var listener = new TcpListener(IPAddress.Loopback, port);
        try
        {
            listener.Server.ExclusiveAddressUse = true;
            listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);
            listener.Start();
            return listener;
        }
        catch
        {
            listener.Dispose();
            throw;
        }
    }

    private static int CreateProcessOffset()
    {
        unchecked
        {
            var hash = Environment.ProcessId;
            foreach (var ch in AppContext.BaseDirectory)
                hash = (hash * 31) + ch;

            return hash & int.MaxValue;
        }
    }

    /// <summary>Tells whether the port can be bound right now, without listening on it.</summary>
    /// <param name="port">The loopback port to check.</param>
    /// <returns><see langword="true" /> when a bind succeeded.</returns>
    /// <remarks>
    /// The check binds and closes a socket that never listens, so it leaves no closed listener behind that could keep the port busy
    /// for the real bind that follows. It is as strict as <see cref="BindPort" />: the port must not be bound by anything else.
    /// </remarks>
    private static bool IsBindable(int port)
    {
        try
        {
            using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            socket.ExclusiveAddressUse = true;
            socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);
            socket.Bind(new IPEndPoint(IPAddress.Loopback, port));
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private static bool ProbeBind(int port)
    {
        try
        {
            using var listener = new TcpListener(IPAddress.Loopback, port);
            listener.Server.ExclusiveAddressUse = true;
            listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);
            listener.Start();

            // If Start() succeeds, port is bindable -> release immediately
            listener.Stop();
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private bool FitsInRange(int candidate, int count)
    {
        var offset = (candidate - _start) % _rangeSize;
        if (offset < 0)
            offset += _rangeSize;
        return offset + count <= _rangeSize;
    }

    private int NextCandidate()
    {
        var cur = Interlocked.Increment(ref _next);
        var offset = (cur - _start) % _rangeSize;
        if (offset < 0)
            offset += _rangeSize;
        return _start + offset;
    }

    private int ResolveWithinRange(int candidate)
    {
        var offset = (candidate - _start) % _rangeSize;
        if (offset < 0)
            offset += _rangeSize;
        return _start + offset;
    }

    private bool TryReserve(int start, int[] ports)
    {
        var reservedCount = 0;
        try
        {
            for (var i = 0; i < ports.Length; i++)
            {
                var port = start + i;
                if (!Reserved.TryAdd(port, 0))
                    return false;

                try
                {
                    var listener = BindPort(port);
                    ports[i] = port;
                    reservedCount++;
                    _heldPorts[port] = listener;
                    _ = _allocatedPorts.TryAdd(port, 0);
                }
                catch (SocketException)
                {
                    // The port was reserved but could not be bound; drop its reservation before failing.
                    _ = Reserved.TryRemove(port, out _);
                    return false;
                }
            }

            return true;
        }
        finally
        {
            if (reservedCount < ports.Length)
            {
                for (var i = reservedCount - 1; i >= 0; i--)
                {
                    var port = ports[i];
                    _ = _heldPorts.TryRemove(port, out var listener);
                    listener?.Dispose();
                    _ = Reserved.TryRemove(port, out _);
                    _ = _allocatedPorts.TryRemove(port, out _);
                }
            }
        }
    }

    private void WaitUntilBindable(int port)
    {
        var started = Stopwatch.GetTimestamp();
        while (!_isBindable(port) && Stopwatch.GetElapsedTime(started) < _releaseSettleTimeout)
            _ = SpinWait.SpinUntil(static () => false, ReleaseSettlePollMilliseconds);
    }

    /// <summary>Reserves loopback endpoints without accepting peers before the child starts.</summary>
    private sealed class LocalhostHold : IDisposable
    {
        private readonly Socket _ipv4;
        private readonly Socket? _ipv6;

        internal LocalhostHold(int port)
        {
            _ipv4 = Bind(IPAddress.Loopback, port);
            try
            {
                if (Socket.OSSupportsIPv6)
                    _ipv6 = Bind(IPAddress.IPv6Loopback, port);
            }
            catch
            {
                _ipv4.Dispose();
                throw;
            }
        }

        public void Dispose()
        {
            _ipv6?.Dispose();
            _ipv4.Dispose();
        }

        private static Socket Bind(IPAddress address, int port)
        {
            var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                socket.ExclusiveAddressUse = true;
                socket.Bind(new IPEndPoint(address, port));

                // The Unix TCP bind helper enables SO_REUSEADDR immediately before the native bind.
                if (!OperatingSystem.IsWindows())
                    socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);

                return socket;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }
    }
}

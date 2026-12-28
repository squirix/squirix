using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Transport;

namespace Squirix.Server.TestKit.Mtls;

/// <summary>Keeps the certificate material for one test node startup's outbound socket options alive.</summary>
[Mutable]
internal sealed class PeerOptionsLifetime : IDisposable
{
    private readonly Lock _gate = new();
    private int _disposed;
    private MtlsCertificate.Hold? _hold;

    private bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        lock (_gate)
        {
            _hold?.Dispose();
            _hold = null;
        }
    }

    internal void Hold(MtlsCertificate.Hold hold)
    {
        lock (_gate)
        {
            if (IsDisposed)
            {
                hold.Dispose();
                return;
            }

            _hold = hold;
        }
    }

    internal void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(IsDisposed, this);
}

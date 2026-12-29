using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Threading;

namespace Squirix.Server.ClusterRuntime;

/// <summary>One outbound call's lease on a pooled channel; the pool drains every lease before it disposes the channel.</summary>
/// <remarks>
/// Dispose the lease exactly once, with <see langword="using" />, after the call completed. Issue calls with <see cref="Token" />, which the pool cancels when it starts to
/// dispose.
/// </remarks>
[Immutable]
internal readonly record struct ServerChannelLease : IDisposable
{
    private readonly QuiescenceGate? _calls;
    private readonly CancellationTokenSource? _cancellation;

    internal ServerChannelLease(IPeerClient client, CancellationTokenSource? cancellation, QuiescenceGate calls, CancellationToken token)
    {
        Client = client;
        Token = token;
        _cancellation = cancellation;
        _calls = calls;
    }

    /// <summary>Gets the pooled channel.</summary>
    internal IPeerClient Client { get; }

    /// <summary>Gets the token of the call: the caller's token linked with the pool's disposal, or the pool's disposal token alone when the caller's cannot cancel.</summary>
    internal CancellationToken Token { get; }

    /// <summary>Ends the lease: the pool may dispose the channel once every lease ended. A default lease does nothing.</summary>
    public void Dispose()
    {
        if (_calls == null)
            return;

        _cancellation?.Dispose();
        _calls.Exit();
    }
}

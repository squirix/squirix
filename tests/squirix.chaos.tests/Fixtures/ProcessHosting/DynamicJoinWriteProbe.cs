extern alias Sdk;

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using CacheSdk = Sdk::Squirix;

namespace Squirix.ChaosTests.Fixtures.ProcessHosting;

/// <summary>Keeps one writer active on a separate range while the cluster changes ownership of the tested range.</summary>
internal sealed class DynamicJoinWriteProbe : IAsyncDisposable
{
    private const string DefinitiveRouteRefusal = "cluster_route_unavailable";
    private readonly CacheSdk.ICache<string> _cache;
    private readonly TaskCompletionSource _firstWrite = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly string _key;
    private readonly Task _writer;
    private long _acknowledged;
    private long _preflightRefusals;
    private int _stopping;

    internal DynamicJoinWriteProbe(CacheSdk.ICache<string> cache, string key, CancellationToken cancellationToken)
    {
        _cache = cache;
        _key = key;
        _writer = WriteUntilStoppedAsync(cancellationToken);
    }

    internal long Acknowledged => Interlocked.Read(ref _acknowledged);

    public async ValueTask DisposeAsync()
    {
        _ = Interlocked.Exchange(ref _stopping, 1);
        await _writer.ConfigureAwait(false);
    }

    internal async Task VerifyAdvancedAsync(long before, CancellationToken token)
    {
        _ = await Assert.That(Acknowledged).IsGreaterThan(before);
        await DisposeAsync().ConfigureAwait(false);
        var through = Acknowledged;
        var read = await _cache.GetValueAsync(_key, token).ConfigureAwait(false);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, through.ToString(CultureInfo.InvariantCulture)));
        var progress = $"Stationary writes before join {before}, after join {through}, definite preflight refusals {_preflightRefusals}";
        await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(progress.AsMemory(), token);
    }

    internal async Task WaitForFirstWriteAsync(CancellationToken token)
    {
        var completed = await Task.WhenAny(_firstWrite.Task, _writer).WaitAsync(token).ConfigureAwait(false);
        await completed.ConfigureAwait(false);
    }

    private async Task WriteUntilStoppedAsync(CancellationToken cancellationToken)
    {
        var sequence = 0L;
        while (Volatile.Read(ref _stopping) == 0)
        {
            var next = checked(sequence + 1);
            try
            {
                await _cache.SetAsync(_key, next.ToString(CultureInfo.InvariantCulture), cancellationToken: cancellationToken).ConfigureAwait(false);
                sequence = next;
                _ = Interlocked.Exchange(ref _acknowledged, sequence);
                _ = _firstWrite.TrySetResult();
            }
            catch (SquirixTransportException error) when (error.StatusCode == CacheTransportStatusCode.Unavailable &&
                                                          string.Equals(error.Status.Detail, DefinitiveRouteRefusal, StringComparison.Ordinal))
            {
                // This refusal occurs before append. Preserve the last observed acknowledgement.
                _preflightRefusals++;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(35), TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }
    }
}

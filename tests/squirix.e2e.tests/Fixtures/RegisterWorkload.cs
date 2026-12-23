using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Transport;

namespace Squirix.E2ETests.Fixtures;

/// <summary>
/// Records SDK calls in a <see cref="RegisterHistory" />. An optional independent writer contests the first key
/// using a disjoint sequence of positive values.
/// </summary>
/// <remarks>
/// The workload is bounded by its operation counts, not by time. Expected transport failures distinguish refused writes from unknown outcomes.
/// The writer goes on with the next value. A failed read is counted. Any other failure, the cancellation of the test
/// token included, ends the workload with that exception.
/// </remarks>
internal sealed class RegisterWorkload
{
    private readonly string[] _keys;
    private readonly ICache<long> _reader;
    private readonly ICache<long> _writer;

    /// <summary>Initializes a new instance of the <see cref="RegisterWorkload" /> class.</summary>
    /// <param name="writer">The cache the writers write through.</param>
    /// <param name="reader">The cache the readers read through, opened on a second client.</param>
    /// <param name="keys">The register keys; each must be absent when the workload starts.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null" />.</exception>
    /// <exception cref="ArgumentException"><paramref name="keys" /> is empty.</exception>
    internal RegisterWorkload(ICache<long> writer, ICache<long> reader, IReadOnlyCollection<string> keys)
    {
        ArgumentNullException.ThrowIfNull(writer);
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count == 0)
            throw new ArgumentException("At least one register key is required.", nameof(keys));

        _writer = writer;
        _reader = reader;
        _keys = [.. keys];
        if (writer is IIdentifiedCache<long> remote)
        {
            if (reader is not IIdentifiedCache<long> other || remote.Namespace != other.Namespace)
                throw new ArgumentException("Register clients must use the same namespace.", nameof(reader));
            History = new RegisterHistory { Namespace = remote.Namespace, Keys = _keys };
        }
    }

    private ICache<long>? Contender { get; init; }

    internal static RegisterWorkload Capture(ICache<long> writer, ICache<long> reader, IReadOnlyCollection<string> keys, ICache<long>? contender = null)
    {
        if (writer is not IIdentifiedCache<long> primary || reader is not IIdentifiedCache<long>)
            throw new InvalidOperationException("Process histories require SDK operation identities.");

        if (contender != null && (ReferenceEquals(contender, writer) || ReferenceEquals(contender, reader) ||
            contender is not IIdentifiedCache<long> other || other.Namespace != primary.Namespace))
            throw new ArgumentException("The competing writer requires an independent client in the same namespace.", nameof(contender));

        return new RegisterWorkload(writer, reader, keys) { Contender = contender, Pace = TimeSpan.FromMilliseconds(100) };
    }

    /// <summary>Gets the history the workload records into.</summary>
    internal RegisterHistory History { get; } = new();

    /// <summary>Gets the time between two operations of one writer or reader; <see langword="null" /> runs them back to back.</summary>
    /// <remarks>A paced workload bounds the number of operations a long fault schedule records.</remarks>
    internal TimeSpan? Pace { get; init; }

    /// <summary>Runs the writers and readers of every key at once and completes when all of them have run their operations.</summary>
    /// <param name="writesPerKey">The number of writes of each key.</param>
    /// <param name="readsPerKey">The number of reads of each key.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when every operation has run.</returns>
    /// <exception cref="ArgumentOutOfRangeException">A count is negative.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken" /> was canceled.</exception>
    internal Task RunAsync(int writesPerKey, int readsPerKey, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(writesPerKey);
        ArgumentOutOfRangeException.ThrowIfNegative(readsPerKey);
        return RunCoreAsync((writesPerKey, readsPerKey, null, 0), cancellationToken);
    }

    /// <summary>
    /// Runs the writers and readers of every key at once until a task completes, then lets each of them run a fixed number of further
    /// operations, so the workload is known to cover the time after that task.
    /// </summary>
    /// <param name="until">The task; a writer or reader counts its further operations from the first one it starts after the task completed.</param>
    /// <param name="after">The number of operations each writer and each reader runs once the task completed.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when every writer and reader has run its further operations.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="until" /> is <see langword="null" />.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="after" /> is negative.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken" /> was canceled.</exception>
    internal Task RunUntilAsync(Task until, int after, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(until);
        ArgumentOutOfRangeException.ThrowIfNegative(after);
        return RunCoreAsync((Writes: int.MaxValue, Reads: int.MaxValue, Until: until, After: after), cancellationToken);
    }

    /// <summary>Tells whether a writer or reader starts one more operation, and counts it when it runs after the stop task completed.</summary>
    /// <param name="limit">The operation count, and the stop task with the number of operations after it.</param>
    /// <param name="done">The number of operations run so far.</param>
    /// <param name="tail">The number of operations run since the stop task completed.</param>
    /// <returns><see langword="true" /> when the operation runs.</returns>
    private static bool Continues((int Count, Task? Until, int After) limit, int done, ref int tail)
    {
        if (done >= limit.Count)
            return false;

        if (limit.Until is not { IsCompleted: true })
            return true;

        if (tail >= limit.After)
            return false;

        tail++;
        return true;
    }

    private PeriodicTimer? CreatePacer() => Pace is { } pace ? new PeriodicTimer(pace, TimeProvider.System) : null;

    private Task RunCoreAsync((int Writes, int Reads, Task? Until, int After) limit, CancellationToken cancellationToken)
    {
        var calls = new Task[(_keys.Length * 2) + (Contender == null ? 0 : 1)];
        if (Contender != null)
            calls[^1] = WriteAsync(Contender, _keys[0], (limit.Writes, limit.Until, limit.After), cancellationToken);
        for (var i = 0; i < _keys.Length; i++)
        {
            calls[2 * i] = WriteAsync(_writer, _keys[i], (limit.Writes, limit.Until, limit.After), cancellationToken);
            calls[(2 * i) + 1] = ReadAsync(_keys[i], (limit.Reads, limit.Until, limit.After), cancellationToken);
        }

        return Task.WhenAll(calls);
    }

    private async Task ReadAsync(string key, (int Count, Task? Until, int After) limit, CancellationToken cancellationToken)
    {
        await Task.Yield();
        using var pacer = CreatePacer();
        var tail = 0;
        for (var i = 0; Continues(limit, i, ref tail); i++)
        {
            if (pacer != null)
                _ = await pacer.WaitForNextTickAsync(cancellationToken);

            try
            {
                _ = await History.ReadRegisterAsync(_reader, key, cancellationToken);
            }
            catch (SquirixTransportException error) when (ExpectedFailure(error))
            {
                // A failed read has no effect on the register model.
            }
        }
    }

    private async Task WriteAsync(ICache<long> client, string key, (int Count, Task? Until, int After) limit, CancellationToken cancellationToken)
    {
        await Task.Yield();
        using var pacer = CreatePacer();
        var tail = 0;
        var done = 0;
        var stride = Contender != null && key == _keys[0] ? 2L : 1L;
        for (var value = ReferenceEquals(client, Contender) ? 2L : 1L; Continues(limit, done, ref tail); value += stride, done++)
        {
            if (pacer != null)
                _ = await pacer.WaitForNextTickAsync(cancellationToken);

            try
            {
                await History.WriteRegisterAsync(client, key, value, cancellationToken);
            }
            catch (Exception exception) when (exception is CommitOutcomeUnknownException ||
                (exception is SquirixTransportException error && ExpectedFailure(error)))
            {
                // The observer recorded a definite refusal or an unknown outcome before propagation.
            }
        }
    }

    internal static bool ExpectedFailure(SquirixTransportException error) =>
        error.Status.IsRouteRefusal || error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded or
            CacheTransportStatusCode.ResourceExhausted;
}

internal static class RegisterCapture
{
    internal static async Task<CacheValueResult<long>> ReadRegisterAsync(this RegisterHistory history, ICache<long> cache, string key, CancellationToken token)
    {
        Validate(history, cache);
        var id = Guid.NewGuid().ToString("N");
        var (client, invoke, start) = history.Begin(cache);
        CacheValueResult<long> read;
        try
        {
            read = await cache.GetValueAsync(key, token);
        }
        catch
        {
            var (failure, stopped) = history.End();
            history.RecordReadFailure(key, start, stopped, new RegisterStamp(client, id, invoke, failure, true));
            throw;
        }

        var (completion, end) = history.End();
        if (read.Found && read.Value <= 0)
            throw new InvalidOperationException("A present register must hold a positive value.");
        history.RecordRead(new RegisterRead(key, start, end, read.Found ? read.Value : 0L)
        {
            Stamp = new RegisterStamp(client, id, invoke, completion, false),
        });
        return read;
    }

    internal static async Task WriteRegisterAsync(this RegisterHistory history, ICache<long> cache, string key, long value, CancellationToken token)
    {
        Validate(history, cache);
        var id = Guid.CreateVersion7().ToString("N");
        var (client, invoke, start) = history.Begin(cache);
        var attempts = ImmutableArray.CreateBuilder<RegisterAttempt>();
        var uncertain = false;
        var acked = false;
        var refused = false;
        try
        {
            if (cache is IIdentifiedCache<long> remote)
                await remote.SetWithIdentityAsync(key, value, null, id, Observe, token);
            else
                await cache.SetAsync(key, value, cancellationToken: token);
            acked = true;
        }
        catch (SquirixTransportException error) when (RegisterAttempt.Refusal(error))
        {
            refused = !uncertain;
            throw;
        }
        finally
        {
            var (completion, end) = history.End();
            history.RecordWrite(new RegisterWrite(key, value, start, end, acked)
            {
                Attempts = attempts.ToImmutable(),
                Stamp = new RegisterStamp(client, id, invoke, completion, refused),
            });
        }

        void Observe(SetAttempt attempt)
        {
            var item = RegisterAttempt.Capture(attempts.Count + 1, attempt);
            attempts.Add(item);
            uncertain |= item.Outcome == "info";
        }
    }

    private static void Validate(RegisterHistory history, ICache<long> cache)
    {
        if (history.Namespace != null && (cache is not IIdentifiedCache<long> remote || remote.Namespace != history.Namespace))
            throw new InvalidOperationException("Register namespace changed during capture.");
    }
}

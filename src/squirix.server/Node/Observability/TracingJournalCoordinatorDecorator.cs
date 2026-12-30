using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Observability;

/// <summary>Adds OpenTelemetry spans around journal coordinator operations.</summary>
[Immutable]
internal sealed class TracingJournalCoordinatorDecorator : IJournalCoordinator
{
    private readonly EventHandler _forwardOnAppended;
    private readonly IJournalCoordinator _inner;

    internal TracingJournalCoordinatorDecorator(IJournalCoordinator inner, IJournalOperationTracer tracer)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(tracer);
        _inner = inner;
        AppendTracer = tracer;
        _forwardOnAppended = ForwardOnAppended;
        _inner.OnAppended += _forwardOnAppended;
    }

    public event EventHandler? OnAppended;

    public WalReadyQueue? ReadyQueue => _inner.ReadyQueue;

    public long AppendedBytes => _inner.AppendedBytes;

    public long AppendedOps => _inner.AppendedOps;

    public bool AtHighWater => _inner.AtHighWater;

    public int CurrentSegmentIndex => _inner.CurrentSegmentIndex;

    public long HighWaterBytes => _inner.HighWaterBytes;

    public QuiescenceGate InFlightApplyGate => _inner.InFlightApplyGate;

    public bool IsJournalGroupCommitEnabled => _inner.IsJournalGroupCommitEnabled;

    public long MaxBytes => _inner.MaxBytes;

    public ulong NextSequence => _inner.NextSequence;

    public double RecentAppendLatencyMs => _inner.RecentAppendLatencyMs;

    public long UsedBytes => _inner.UsedBytes;

    public IJournalOperationTracer AppendTracer { get; }

    public ValueTask AwaitDurabilityCommitAsync(CancellationToken cancellationToken) =>
        AppendTracer.IsEnabled ? AwaitDurabilityCommitTracedAsync(cancellationToken) : _inner.AwaitDurabilityCommitAsync(cancellationToken);

    /// <summary>Detaches from the inner journal without disposing it.</summary>
    /// <returns>A completed task.</returns>
    /// <remarks>
    /// The decorator does not own the journal: its owner disposes it once. The container tracks this decorator under several
    /// registrations and disposes it before that owner, so passing the dispose through would let a journal that fails to shut
    /// down abort the disposal of every other service.
    /// </remarks>
    public ValueTask DisposeAsync()
    {
        _inner.OnAppended -= _forwardOnAppended;
        return ValueTask.CompletedTask;
    }

    public ValueTask<TResult> ExecuteSnapshotCutAsync<TState, TBarrier, TResult>(
        TState state,
        Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        Func<TState, ulong, TBarrier, CancellationToken, ValueTask<TResult>> buildOutsideBarrier,
        CancellationToken cancellationToken) =>
        AppendTracer.IsEnabled
            ? TracedAsync(
                JournalOperationKind.SnapshotCut,
                null,
                (state, captureUnderBarrier, buildOutsideBarrier, cancellationToken),
                static (inner, args) => inner.ExecuteSnapshotCutAsync(args.state, args.captureUnderBarrier, args.buildOutsideBarrier, args.cancellationToken))
            : _inner.ExecuteSnapshotCutAsync(state, captureUnderBarrier, buildOutsideBarrier, cancellationToken);

    public void FailJournalPipeline(Exception reason) => _inner.FailJournalPipeline(reason);

    public Exception? GetJournalThreadFailure() => _inner.GetJournalThreadFailure();

    public ValueTask WaitForStartupAsync(CancellationToken cancellationToken) => AppendTracer.IsEnabled
        ? TracedAsync(JournalOperationKind.WaitForStartup, null, cancellationToken, static (inner, token) => inner.WaitForStartupAsync(token))
        : _inner.WaitForStartupAsync(cancellationToken);

    /// <summary>Waits for durability inside a span that starts and ends in this async method.</summary>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the inner wait does.</returns>
    /// <remarks>
    /// Without a listener the decorator returns the inner wait as is and skips a state machine. With one, the span must not start in the
    /// synchronous caller: its activity would stay the caller's current one after the await. Every traced operation follows this shape.
    /// </remarks>
    private async ValueTask AwaitDurabilityCommitTracedAsync(CancellationToken cancellationToken)
    {
        JournalOperationTraceContext? traceContext = null;
        using var scope = AppendTracer.Begin(JournalOperationKind.AwaitDurabilityCommit, in traceContext);
        await _inner.AwaitDurabilityCommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private void ForwardOnAppended(object? sender, EventArgs e) => OnAppended?.Invoke(this, e);

    /// <summary>Runs an inner operation inside a span that starts and ends in this async method.</summary>
    /// <typeparam name="TState">The operation argument type.</typeparam>
    /// <param name="kind">The traced operation kind.</param>
    /// <param name="context">The trace context of the span.</param>
    /// <param name="state">The operation arguments.</param>
    /// <param name="invoke">Calls the inner journal.</param>
    /// <returns>A task that completes when the inner operation does.</returns>
    private async ValueTask TracedAsync<TState>(JournalOperationKind kind, JournalOperationTraceContext? context, TState state, Func<IJournalCoordinator, TState, ValueTask> invoke)
    {
        using var scope = AppendTracer.Begin(kind, in context);
        await invoke(_inner, state).ConfigureAwait(false);
    }

    /// <summary>Runs an inner operation inside a span that starts and ends in this async method.</summary>
    /// <typeparam name="TState">The operation argument type.</typeparam>
    /// <typeparam name="TResult">The operation result type.</typeparam>
    /// <param name="kind">The traced operation kind.</param>
    /// <param name="context">The trace context of the span.</param>
    /// <param name="state">The operation arguments.</param>
    /// <param name="invoke">Calls the inner journal.</param>
    /// <returns>A task that yields the inner result.</returns>
    private async ValueTask<TResult> TracedAsync<TState, TResult>(
        JournalOperationKind kind,
        JournalOperationTraceContext? context,
        TState state,
        Func<IJournalCoordinator, TState, ValueTask<TResult>> invoke)
    {
        using var scope = AppendTracer.Begin(kind, in context);
        return await invoke(_inner, state).ConfigureAwait(false);
    }
}

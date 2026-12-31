using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Observability;

/// <summary>Verifies <see cref="TracingJournalCoordinatorDecorator" /> passes expected trace context to <see cref="IJournalOperationTracer" />.</summary>
[Immutable]
public sealed class TracingJournalCoordinatorDecoratorTests : IsolatedStorageTestBase
{
    private static readonly IJournalOperationTraceScope SharedScope = CreateNullScope();

    /// <summary>Append put through the decorator begins a journal put trace scope.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendPutAsyncCreatesJournalPutSpan(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var beginCalls = new List<(JournalOperationKind Kind, JournalOperationTraceContext Context)>();
        await using var journal = new TracingJournalCoordinatorDecorator(core, CreateRecordingTracer(beginCalls));

        var payload = JournalEntryPayloadKit.EncodePut("v");
        await ExecuteAsync(journal, CacheKey.Default("trace-key"), payload, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        var (_, context) = await Assert.That(beginCalls).HasSingleItem(static call => call.Kind is JournalOperationKind.Put);
        _ = await Assert.That(context.PayloadBytes).IsEqualTo(payload.Length);
    }

    /// <summary>With a listener attached, journal puts and removes still produce spans with the namespace and payload tags.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendsCreateSpansWithListener(CancellationToken cancellationToken)
    {
        var key = new CacheKey($"trace-ns-{Guid.NewGuid():N}", "key");
        var payload = JournalEntryPayloadKit.EncodePut("v");
        var spans = new List<Activity>();
        var spansLock = new Lock();
        using var listener = new ActivityListener();
        listener.ShouldListenTo = static source => string.Equals(source.Name, ActivitySourceHolder.SourceName, StringComparison.OrdinalIgnoreCase);
        listener.Sample = static (ref _) => ActivitySamplingResult.AllData;
        listener.ActivityStopped = activity =>
        {
            if (!string.Equals(activity.GetTagItem("journal.namespace") as string, key.Namespace, StringComparison.Ordinal))
                return;

            lock (spansLock)
                spans.Add(activity);
        };
        ActivitySource.AddActivityListener(listener);
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await using var journal = new TracingJournalCoordinatorDecorator(core, new OpenTelemetryJournalOperationTracer());

        await ExecuteAsync(journal, key, payload, cancellationToken, "victim");
        var blockBytes = core.AppendedBytes;
        await ExecuteAsync(journal, key, null, cancellationToken);

        Activity[] captured;
        lock (spansLock)
            captured = [.. spans];

        var put = await Assert.That(captured).HasSingleItem(static span => string.Equals(span.DisplayName, "journal.put", StringComparison.Ordinal));
        _ = await Assert.That(put.GetTagItem("journal.block.total_bytes")).IsEqualTo(ActivityTagValues.Int32(Convert.ToInt32(blockBytes)));
        _ = await Assert.That(put.GetTagItem("journal.bytes_payload")).IsEqualTo(ActivityTagValues.Int32(payload.Length));
        _ = await Assert.That(captured).HasSingleItem(static span => string.Equals(span.DisplayName, "journal.remove", StringComparison.Ordinal));
    }

    /// <summary>The local WAL sync outlives replica apply and reports late errors independently.</summary>
    /// <param name="fail">Whether to fail the local flush.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReplicaSyncHasIndependentSpan(bool fail, CancellationToken cancellationToken)
    {
        var key = new CacheKey($"replica-{Guid.NewGuid():N}", "key");
        var applied = new TaskCompletionSource<Activity>(TaskCreationOptions.RunContinuationsAsynchronously);
        var synced = new TaskCompletionSource<Activity>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = new ActivityListener();
        listener.ShouldListenTo = static source => string.Equals(source.Name, ActivitySourceHolder.SourceName, StringComparison.Ordinal);
        listener.Sample = static (ref _) => ActivitySamplingResult.AllData;
        listener.ActivityStopped = activity =>
        {
            if (!string.Equals(activity.GetTagItem("journal.namespace") as string, key.Namespace, StringComparison.Ordinal))
                return;

            if (string.Equals(activity.DisplayName, "journal.replica_sync", StringComparison.Ordinal))
                _ = synced.TrySetResult(activity);
            if (string.Equals(activity.DisplayName, "journal.put", StringComparison.Ordinal))
                _ = applied.TrySetResult(activity);
        };
        ActivitySource.AddActivityListener(listener);
        await using var host = await StallableJournal.CreateAsync(Dir, true, cancellationToken);
        await using var journal = new TracingJournalCoordinatorDecorator(host.Journal, new OpenTelemetryJournalOperationTracer());
        var bound = TimeSpan.FromSeconds(10);
        host.Writer.Flush.Arm();
        try
        {
            await ExecuteAsync(journal, key, JournalEntryPayloadKit.EncodePut("value"), cancellationToken, replica: true).AsTask().WaitAsync(bound, TimeProvider.System, cancellationToken);
            await host.Writer.Flush.Entered.WaitAsync(bound, TimeProvider.System, cancellationToken);
            _ = await Assert.That(applied.Task.IsCompletedSuccessfully).IsTrue();
            _ = await Assert.That(synced.Task.IsCompleted).IsFalse();
            if (fail)
                host.Writer.Flush.ReleaseWithFailure(new IOException("late sync failure"));
        }
        finally
        {
            host.Writer.ReleaseAll();
        }

        var apply = await applied.Task.WaitAsync(bound, TimeProvider.System, cancellationToken);
        var sync = await synced.Task.WaitAsync(bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(sync.ParentSpanId).IsEqualTo(apply.SpanId);
        _ = await Assert.That(apply.Status).IsEqualTo(ActivityStatusCode.Unset);
        _ = await Assert.That(sync.Status).IsEqualTo(fail ? ActivityStatusCode.Error : ActivityStatusCode.Unset);
    }

    /// <summary>Without tracing, puts and removes reach the inner journal without a span and its fault passes through unchanged.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendsPassThroughWithoutTracing(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var tracer = IJournalOperationTracer.Mock(MockBehavior.Strict);
        _ = tracer.IsEnabled.Returns(false);
        await using var journal = new TracingJournalCoordinatorDecorator(core, tracer.Object);
        var key = CacheKey.Default("k");
        await ExecuteAsync(journal, key, JournalEntryPayloadKit.EncodePut("v"), cancellationToken);
        await ExecuteAsync(journal, key, null, cancellationToken);
        _ = await Assert.That(core.AppendedOps).IsEqualTo(2L);
        var failure = new InvalidOperationException("append failed");
        core.FailJournalPipeline(failure);
        var thrown = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            ExecuteAsync(journal, key, null, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(thrown.InnerException).IsSameReferenceAs(failure);
    }

    /// <summary>A durability wait that finishes asynchronously leaves the caller's current activity as it was, not the closed wait span.</summary>
    [Test]
    public async Task AwaitDurabilityKeepsCurrentActivity()
    {
        using var listener = ActivityListenerTestKit.CreateSquirixSamplingListener();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var innerExpectations = IJournalCoordinator.Mock(MockBehavior.Strict);
        _ = innerExpectations.AwaitDurabilityCommitAsync(Arg.Any<CancellationToken>()).ReturnsAsync(new ValueTask(release.Task));
        await using var journal = new TracingJournalCoordinatorDecorator(innerExpectations.Object, new OpenTelemetryJournalOperationTracer());
        using var outer = ActivitySourceHolder.StartInternal("outer");

        var wait = journal.AwaitDurabilityCommitAsync(CancellationToken.None);
        release.SetResult();
        await wait;

        _ = await Assert.That(Activity.Current).IsSameReferenceAs(outer);
    }

    /// <summary>Disposing the decorator leaves the journal it does not own open for its owner.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeLeavesInnerJournalOpen(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var journal = new TracingJournalCoordinatorDecorator(core, IJournalOperationTracer.Mock(MockBehavior.Strict).Object);

        await journal.DisposeAsync();
        await core.AppendPutAsync(CacheKey.Default("owner-key"), JournalEntryPayloadKit.EncodePut("v"), cancellationToken);
        await core.AwaitDurabilityCommitAsync(cancellationToken);

        _ = await Assert.That(core.AppendedOps).IsEqualTo(1L);
    }

    /// <summary>Disposing the decorator detaches it: appends to the journal no longer reach the decorator's subscribers.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeStopsForwardingAppends(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var journal = new TracingJournalCoordinatorDecorator(core, IJournalOperationTracer.Mock(MockBehavior.Strict).Object);
        var forwarded = 0;
        journal.OnAppended += (_, _) => Interlocked.Increment(ref forwarded);

        // The journal raises to append to its handlers in subscription order: once this later handler ran, the decorator's would have too.
        var appended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        core.OnAppended += (_, _) => appended.TrySetResult();

        await journal.DisposeAsync();
        await core.AppendPutAsync(CacheKey.Default("detached-key"), JournalEntryPayloadKit.EncodePut("v"), cancellationToken);
        await appended.Task.WaitAsync(cancellationToken);

        _ = await Assert.That(Volatile.Read(ref forwarded)).IsEqualTo(0);
    }

    /// <summary>Journal spans carry no tag with the raw cache key: keys often embed user or tenant identifiers.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalSpansOmitRawCacheKey(CancellationToken cancellationToken)
    {
        var key = new CacheKey($"trace-ns-{Guid.NewGuid():N}", $"secret-{Guid.NewGuid():N}");
        var spans = new List<Activity>();
        var spansLock = new Lock();
        using var listener = new ActivityListener();
        listener.ShouldListenTo = static source => string.Equals(source.Name, ActivitySourceHolder.SourceName, StringComparison.OrdinalIgnoreCase);
        listener.Sample = static (ref _) => ActivitySamplingResult.AllData;
        listener.ActivityStopped = activity =>
        {
            if (!string.Equals(activity.GetTagItem("journal.namespace") as string, key.Namespace, StringComparison.Ordinal))
                return;

            lock (spansLock)
                spans.Add(activity);
        };
        ActivitySource.AddActivityListener(listener);
        var options = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 16 };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await using var journal = new TracingJournalCoordinatorDecorator(core, new OpenTelemetryJournalOperationTracer());

        await ExecuteAsync(journal, key, JournalEntryPayloadKit.EncodePut("v"), cancellationToken);
        await ExecuteAsync(journal, key, null, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        Activity[] captured;
        lock (spansLock)
            captured = [.. spans];

        _ = await Assert.That(captured).Contains(static span => string.Equals(span.DisplayName, "journal.put", StringComparison.Ordinal));
        _ = await Assert.That(captured).Contains(static span => string.Equals(span.DisplayName, "journal.remove", StringComparison.Ordinal));
        foreach (var span in captured)
            foreach (var tag in span.Tags)
                _ = await Assert.That(tag.Value?.Contains(key.Key, StringComparison.Ordinal) == true).IsFalse();
    }

    /// <summary>Non-key operations keep a null context and bypass the tracer when disabled.</summary>
    /// <param name="tracingEnabled">Whether the tracer is enabled.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task NonKeyOperationsKeepNullContext(bool tracingEnabled, CancellationToken cancellationToken)
    {
        var calls = new List<(JournalOperationKind Kind, JournalOperationTraceContext? Context)>();
        var tracerExpectations = IJournalOperationTracer.Mock(MockBehavior.Strict);
        _ = tracerExpectations.IsEnabled.Returns(tracingEnabled);
        if (tracingEnabled)
        {
            _ = tracerExpectations.Begin(Arg.Any<JournalOperationKind>(), Arg.Any<JournalOperationTraceContext?>()).Returns((kind, context) =>
            {
                calls.Add((kind, context));
                return SharedScope;
            });
        }

        var innerExpectations = IJournalCoordinator.Mock(MockBehavior.Strict);
        _ = innerExpectations.WaitForStartupAsync(Arg.Any<CancellationToken>()).ReturnsAsync(ValueTask.CompletedTask);
        _ = innerExpectations.AwaitDurabilityCommitAsync(Arg.Any<CancellationToken>()).ReturnsAsync(ValueTask.CompletedTask);
        await using var journal = new TracingJournalCoordinatorDecorator(innerExpectations.Object, tracerExpectations.Object);

        await journal.WaitForStartupAsync(cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        _ = await Assert.That(calls.Count).IsEqualTo(tracingEnabled ? 2 : 0);
        if (tracingEnabled)
        {
            _ = await Assert.That(calls[0].Kind).IsEqualTo(JournalOperationKind.WaitForStartup);
            _ = await Assert.That(calls[1].Kind).IsEqualTo(JournalOperationKind.AwaitDurabilityCommit);
            _ = await Assert.That(calls[0].Context).IsNull();
            _ = await Assert.That(calls[1].Context).IsNull();
        }
    }

    /// <summary>Ensures traced journal puts reflect strict fsync and group-commit settings from persistence options.</summary>
    /// <param name="groupCommitEnabled">Whether the journal uses grouped durability.</param>
    /// <param name="groupCommitMaxWaitMilliseconds">Maximum batching delay for a grouped journal.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true, 5)]
    [Arguments(true, 0)]
    [Arguments(false, 0)]
    public async Task PutAsyncContextReflectsDurability(bool groupCommitEnabled, int groupCommitMaxWaitMilliseconds, CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(groupCommitMaxWaitMilliseconds),
            JournalGroupCommitMaxBatch = groupCommitEnabled ? 32 : 1,
            JournalMaxSegmentMb = 16,
        };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var core = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var beginCalls = new List<(JournalOperationKind Kind, JournalOperationTraceContext Context)>();
        await using var journal = new TracingJournalCoordinatorDecorator(core, CreateRecordingTracer(beginCalls));

        var payload = JournalEntryPayloadKit.EncodePut("v");
        await ExecuteAsync(journal, CacheKey.Default("trace-key"), payload, cancellationToken);
        if (groupCommitEnabled)
            await journal.AwaitDurabilityCommitAsync(cancellationToken);

        var (_, context) = await Assert.That(beginCalls).HasSingleItem(static call => call.Kind is JournalOperationKind.Put);
        _ = await Assert.That(context.GroupCommitEnabled).IsEqualTo(groupCommitEnabled);
    }

    private static IJournalOperationTraceScope CreateNullScope()
    {
        var expectations = IJournalOperationTraceScope.Mock(MockBehavior.Strict);
        _ = expectations.Dispose();
        return expectations.Object;
    }

    /// <summary>Mocks a tracer that records <see cref="IJournalOperationTracer.Begin" /> calls that carry a trace context.</summary>
    /// <param name="beginCalls">Receives each traced operation kind with its context.</param>
    /// <returns>The mocked tracer.</returns>
    private static IJournalOperationTracer CreateRecordingTracer(List<(JournalOperationKind Kind, JournalOperationTraceContext Context)> beginCalls)
    {
        var expectations = IJournalOperationTracer.Mock(MockBehavior.Strict);
        _ = expectations.IsEnabled.Returns(true);
        _ = expectations.Begin(Arg.Any<JournalOperationKind>(), Arg.Any<JournalOperationTraceContext?>()).Returns((kind, context) =>
        {
            if (context == null)
                return null;
            beginCalls.Add((kind, context));
            return SharedScope;
        });
        return expectations.Object;
    }

    private static async ValueTask ExecuteAsync(TracingJournalCoordinatorDecorator journal, CacheKey key, byte[]? payload, CancellationToken token, string? victim = null, bool replica = false)
    {
        var executor = new DurableMutationExecutor(journal, NullLogger<DurableMutationExecutor>.Instance, victim != null)
        {
            Wal = new WalMutationRoute(journal.ReadyQueue!, static _ => 0),
        };
        _ = await executor.ExecuteAsync(
            key,
            static (_, _) => ValueTask.FromResult(DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<(CacheKey Key, byte[]? Payload, string? Victim), int>(
                (key, payload, victim),
                static (state, reservation) =>
                {
                    if (state.Payload == null)
                        reservation.PublishRemove(state.Key);
                    else if (state.Victim == null)
                        reservation.PublishPut(state.Key, state.Payload);
                    else
                        reservation.PublishPutWithEviction(state.Key, state.Payload, state.Victim);
                },
                static (_, _) => ValueTask.FromResult(1),
                entryBound: payload?.Length ?? 0),
            token,
            replica);
    }
}

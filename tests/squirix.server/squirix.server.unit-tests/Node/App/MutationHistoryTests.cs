using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Scheduler = Squirix.Server.Node.App.MutationScheduler<int, int>;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Checks key-local results against an independent sequential model and records the executor history.</summary>
public sealed class MutationHistoryTests
{
    private const int Count = 512;

    /// <summary>A single cut admits a known backlog, including enough work to force multiple bounded turns.</summary>
    /// <param name="seed">Deterministic key distribution.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(1889)]
    [Arguments(2020)]
    public async Task BacklogMatchesSequentialModel(int seed, CancellationToken cancellationToken)
    {
        var keys = new CacheKey[Count];
        var expected = new int[Count];
        var model = new Dictionary<CacheKey, int>();
        var history = new History(keys);
        var scheduler = new Scheduler(1, Count, Count * 8192, static _ => 0, history.Execute, TimeProvider.System);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var barrier = scheduler.BarrierAsync(() => new ValueTask(release.Task), cancellationToken);
        var tickets = new Task<Scheduler.Ticket>[Count];
        for (var i = 0; i < Count; i++)
        {
            var key = i switch
            {
                0 or 1 => new CacheKey("one", "a"),
                2 => new CacheKey("two", "a"),
                _ => new CacheKey(((i * seed) % 17) < 8 ? "one" : "two", ((i * seed) % 23) < 7 ? "b" : "a"),
            };
            keys[i] = key;
            expected[i] = model[key] = model.GetValueOrDefault(key) + i + 1;
            tickets[i] = scheduler.SubmitAsync(key, i, 8192, cancellationToken).AsTask();
        }

        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(new Scheduler.Counts(0, 0, 0, Count, Count * 8192));
        release.SetResult();
        await barrier.WaitAsync(cancellationToken);
        var accepted = await Task.WhenAll(tickets).WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        await scheduler.StopAsync().WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        for (var i = 0; i < Count; i++)
            _ = await Assert.That(await accepted[i].Completion.WaitAsync(cancellationToken)).IsEqualTo(expected[i]);
        _ = await Assert.That(history.Events.Count).IsEqualTo(Count * 5);
        _ = await Assert.That(history.Events[0]).IsEqualTo((0, "take"));
        _ = await Assert.That(history.Events[5]).IsEqualTo((2, "take"));
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
    }

    /// <summary>Concurrent producers repeatedly reclaim the same two lanes without losing a wake or a command.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ConcurrentArrivalsKeepProducerOrder(CancellationToken cancellationToken)
    {
        const int producers = 8;
        const int length = Count / producers;
        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var order = new List<int>(Count);
        var scheduler = new Scheduler(
            1,
            Count,
            Count,
            static _ => 0,
            work =>
            {
                order.Add(work.Command);
                _ = work.TryComplete(work.Command);
            },
            TimeProvider.System);
        var arrivals = new Task[producers];
        for (var i = 0; i < producers; i++)
            arrivals[i] = ProduceAsync(i);
        start.SetResult();
        await Task.WhenAll(arrivals).WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        await scheduler.StopAsync().WaitAsync(cancellationToken);
        var offsets = new int[producers];
        foreach (var id in order)
        {
            var producer = id / length;
            _ = await Assert.That(id % length).IsEqualTo(offsets[producer]);
            offsets[producer]++;
        }

        _ = await Assert.That(order.Count).IsEqualTo(Count);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));

        async Task ProduceAsync(int producer)
        {
            await start.Task.WaitAsync(cancellationToken);
            var key = CacheKey.Default(producer % 2 == 0 ? "a" : "b");
            var tickets = new Scheduler.Ticket[length];
            for (var i = 0; i < length; i++)
                tickets[i] = await scheduler.SubmitAsync(key, (producer * length) + i, 1, cancellationToken);
            for (var i = 0; i < length; i++)
                _ = await Assert.That(await tickets[i].Completion.WaitAsync(cancellationToken)).IsEqualTo((producer * length) + i);
        }
    }

    /// <summary>A cut requested at any executor phase cannot run until apply and terminal completion.</summary>
    /// <param name="phase">The controlled point at which the executor requests the cut.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments("take")]
    [Arguments("publish")]
    [Arguments("sync")]
    [Arguments("apply")]
    public async Task CutWaitsForCompletion(string phase, CancellationToken cancellationToken)
    {
        var key = CacheKey.Default("a");
        var history = new History([key]);
        var scheduler = new Scheduler(1, 1, 8, static _ => 0, history.Execute, TimeProvider.System);
        Task? cut = null;
        var captured = 0;
        var premature = false;
        var held = default(Scheduler.Counts);
        history.OnPhase = current =>
        {
            if (!string.Equals(current, phase, StringComparison.Ordinal))
                return;
            held = scheduler.Inspect(0);
            cut = scheduler.BarrierAsync(
                () =>
                {
                    captured = history.Events.Count;
                    return ValueTask.CompletedTask;
                },
                cancellationToken);
            premature = cut.IsCompleted;
        };

        var ticket = await scheduler.SubmitAsync(key, 0, 8, cancellationToken);
        _ = await Assert.That(await ticket.Completion.WaitAsync(cancellationToken)).IsEqualTo(1);
        var boundary = await Assert.That(cut).IsNotNull();
        await boundary.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        _ = await Assert.That(held).IsEqualTo(new Scheduler.Counts(1, 8, 1, 0, 0));
        _ = await Assert.That(premature).IsFalse();
        _ = await Assert.That(captured).IsEqualTo(5);
        await scheduler.StopAsync().WaitAsync(cancellationToken);
        _ = await Assert.That(scheduler.Inspect(0)).IsEqualTo(default(Scheduler.Counts));
    }

    private sealed class History
    {
        private readonly CacheKey[] _keys;
        private readonly Dictionary<CacheKey, int> _state = [];

        internal History(CacheKey[] keys)
        {
            _keys = keys;
        }

        internal List<(int Ticket, string Phase)> Events { get; } = [];

        internal Action<string>? OnPhase { get; set; }

        internal void Execute(Scheduler.IExecution work)
        {
            var id = work.Command;
            var key = _keys[id];
            Record(id, "take");
            var next = _state.GetValueOrDefault(key) + id + 1;
            Record(id, "publish");
            Record(id, "sync");
            _state[key] = next;
            Record(id, "apply");
            Record(id, "complete");
            _ = work.TryComplete(next);
        }

        private void Record(int id, string phase)
        {
            Events.Add((id, phase));
            OnPhase?.Invoke(phase);
        }
    }
}

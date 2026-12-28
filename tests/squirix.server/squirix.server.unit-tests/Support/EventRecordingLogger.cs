using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Replication;

namespace Squirix.Server.UnitTests.Support;

/// <summary>Logger double recording the event id, level, exception and formatted message of every entry.</summary>
[ThreadSafe]
internal sealed class EventRecordingLogger : IServerLogger<DurableMutationExecutor>, IServerLogger<FollowerLog>, IServerLogger<Ledger>, IServerLogger<ReplicaGroupCommitter>,
    IServerLogger<ServerClientPool>, IServerLogger<RingAgreement>, IServerLogger<JournalEventLoop>, IServerLogger<ReplicaApplyService>, IServerLogger<ReplicaLogCompactionService>,
    IServerLogger<ReplicaExpirationSweepService>, IServerLogger<LocalExpirationSweepService>, IServerLogger<ReplicaGroupReadinessService>, IServerLogger<ReplicaElectionService>,
    IServerLogger<ReplicaGroupBootstrapService>, IServerLogger<ReplicaGroupAppliers>, IServerLogger<RecoveryService<object?>>, IServerLogger<ReplicaTransferReceiver>,
    IServerLogger<ReplicaStateTransfers>
{
    private readonly ConcurrentDictionary<(int EventId, string Fragment), TaskCompletionSource> _awaited = new();
    private readonly ConcurrentQueue<(int EventId, ServerLogLevel Level, Exception? Cause, string Message)> _events = new();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(ServerLogLevel logLevel) => true;

    public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        var message = formatter(state, exception);
        _events.Enqueue((eventId.Id, logLevel, exception, message));
        foreach (var awaited in _awaited)
        {
            if (!awaited.Value.Task.IsCompleted && awaited.Key.EventId == eventId.Id && message.Contains(awaited.Key.Fragment, StringComparison.Ordinal))
                _ = awaited.Value.TrySetResult();
        }
    }

    /// <summary>Counts the entries with <paramref name="eventId" />.</summary>
    /// <param name="eventId">Event id to count.</param>
    /// <returns>The number of entries logged with the event id.</returns>
    internal int Count(int eventId)
    {
        var count = 0;
        foreach (var (id, _, _, _) in _events)
        {
            if (id == eventId)
                count++;
        }

        return count;
    }

    /// <summary>Counts the entries with <paramref name="eventId" /> whose formatted message contains <paramref name="fragment" />.</summary>
    /// <param name="eventId">Event id to count.</param>
    /// <param name="fragment">Text the formatted message must contain.</param>
    /// <returns>The number of matching entries.</returns>
    internal int Count(int eventId, string fragment)
    {
        var count = 0;
        foreach (var (id, _, _, message) in _events)
        {
            if (id == eventId && message.Contains(fragment, StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    /// <summary>Finds the first entry with <paramref name="eventId" />.</summary>
    /// <param name="eventId">Event id to look for.</param>
    /// <returns>The level and exception of the entry, or <see langword="null" /> when the event was not logged.</returns>
    internal (ServerLogLevel Level, Exception? Cause)? Find(int eventId)
    {
        foreach (var (id, level, cause, _) in _events)
        {
            if (id == eventId)
                return (level, cause);
        }

        return null;
    }

    /// <summary>Finds the formatted message of the first entry with <paramref name="eventId" />.</summary>
    /// <param name="eventId">Event id to look for.</param>
    /// <returns>The formatted message, or <see langword="null" /> when the event was not logged.</returns>
    internal string? FindMessage(int eventId)
    {
        foreach (var (id, _, _, message) in _events)
        {
            if (id == eventId)
                return message;
        }

        return null;
    }

    /// <summary>Returns a task that completes once an entry with <paramref name="eventId" /> is logged, or at once when one already was.</summary>
    /// <param name="eventId">Event id to wait for.</param>
    /// <returns>The task completing on the first entry with the event id.</returns>
    internal Task WhenLoggedAsync(int eventId) => WhenLoggedAsync(eventId, string.Empty);

    /// <summary>
    /// Returns a task that completes once an entry with <paramref name="eventId" /> whose message contains <paramref name="fragment" /> is
    /// logged, or at once when one already was.
    /// </summary>
    /// <param name="eventId">Event id to wait for.</param>
    /// <param name="fragment">Text the formatted message must contain; empty to match every entry.</param>
    /// <returns>The task completing on the first matching entry.</returns>
    internal Task WhenLoggedAsync(int eventId, string fragment)
    {
        var awaited = _awaited.GetOrAdd((eventId, fragment), static _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        if (Logged(eventId, fragment))
            _ = awaited.TrySetResult();

        return awaited.Task;
    }

    private bool Logged(int eventId, string fragment)
    {
        foreach (var (id, _, _, message) in _events)
        {
            if (id == eventId && message.Contains(fragment, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}

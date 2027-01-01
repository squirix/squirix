using System;
using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Samples local state outside the replication and apply paths. No subscriber callback runs here.</summary>
internal sealed class ClusterEventSource
{
    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupRegistry _registry;
    private readonly Lock _sync = new();
    private Dictionary<Guid, (GroupLeaderView Route, bool Contact)> _leaders = [];
    private ClusterEventLog? _log;
    private Dictionary<Guid, (GroupLeaderView Route, bool Contact)> _next = [];
    private ulong _revision;
    private int _subscriptions;

    internal ClusterEventSource(CatalogHostState catalog, ReplicaGroupRegistry registry, TimeProvider clock)
    {
        _catalog = catalog;
        _registry = registry;
        _clock = clock;
    }

    internal ClusterEventLog Log
    {
        get
        {
            lock (_sync)
            {
                if (_log == null)
                {
                    _revision = _catalog.Current?.Revision ?? 0;
                    SampleLeaders(null);
                    _log = new ClusterEventLog(_catalog.Manifest.ClusterId, _catalog.LocalIncarnation, _clock);
                }

                return _log;
            }
        }
    }

    internal string? Capture(ClusterCollection collection) => collection == ClusterCollection.Snapshot ? Log.Capture() : null;

    internal ChangeEvent Project(ClusterEventLog.Entry? entry) => new(Log, _catalog.LocalNodeId, entry, _clock);

    internal IDisposable Subscribe(CancellationToken token)
    {
        if (Interlocked.Increment(ref _subscriptions) <= 32)
            return new Subscription(this, token);

        _ = Interlocked.Decrement(ref _subscriptions);
        throw new InvalidOperationException("The cluster event subscription limit has been reached.");
    }

    internal void Sample()
    {
        lock (_sync)
        {
            if (_log == null)
                return;

            if (_catalog.Current is { } current && current.Revision > _revision)
            {
                ClusterCatalogEvents.Publish(_log, _revision, current);
                _revision = current.Revision;
            }

            SampleLeaders(_log);
        }
    }

    private void SampleLeaders(ClusterEventLog? log)
    {
        _next.Clear();
        var groupIds = _registry.GroupIds;
        for (var i = 0; i < groupIds.Count; i++)
        {
            var id = groupIds[i];
            var group = Guid.Empty;
            if (!id.Equals(CatalogLogCommand.GroupId, StringComparison.Ordinal) && !Guid.TryParseExact(id, "N", out group))
                continue;
            if (!_registry.TryGetState(id, out var election))
                continue;
            if (_next.Count >= Capabilities.ProjectionLimit)
            {
                log?.Publish(new ClusterObservation(EventKind.ResyncRequired, _revision));
                break;
            }

            SampleLeader(group, election, log);
        }

        foreach (var group in _leaders.Keys)
        {
            if (!_next.ContainsKey(group))
                log?.Publish(new ClusterObservation(EventKind.LeadershipChanged, _revision, group == Guid.Empty ? null : group));
        }

        (_leaders, _next) = (_next, _leaders);
    }

    private void SampleLeader(Guid group, ReplicaGroupState election, ClusterEventLog? log)
    {
        var route = election.ReadRoute();
        var contact = election.ObserveStatus().HasMajorityContact;
        _next[group] = (route, contact);
        if (!_leaders.TryGetValue(group, out var before) || before != (route, contact))
            log?.Publish(new ClusterObservation(EventKind.LeadershipChanged, _revision, group == Guid.Empty ? null : group, Term: route.Term));
    }

    private sealed class Subscription : IDisposable
    {
        private readonly CancellationTokenRegistration _registration;
        private ClusterEventSource? _source;

        internal Subscription(ClusterEventSource source, CancellationToken token)
        {
            _source = source;
            _registration = token.UnsafeRegister(static value => (value as Subscription)?.Release(), this);
        }

        public void Dispose()
        {
            _registration.Dispose();
            Release();
        }

        private void Release()
        {
            if (Interlocked.Exchange(ref _source, null) is { } source)
                _ = Interlocked.Decrement(ref source._subscriptions);
        }
    }
}

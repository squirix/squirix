using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Writes a state transfer into the cache of the node: wipes the keys of one group and stores the transferred entries.</summary>
/// <remarks>
///     <para>
///     Every key is removed and every entry stored through the local cache chain the follower apply uses, below memory admission and with the
///     the replica apply context active, so the effects reach memory and the cache journal like applied records do. An entry already past its deadline is
///     stored all the same: on a replicated host expiry is decided by committed records, and the replayed record removes it.
///     </para>
///     <para>
///     A wipe step examines a bounded number of keys of the group. The walk over the node entries is kept between the steps of a group, so a large group
///     is wiped in many short calls without walking the other groups again. Nothing writes the keys of a group meanwhile: the apply driver of the group
///     is held from <see cref="EnterAsync" /> to <see cref="Leave" />.
///     </para>
///     <para>
///     The transfer is the lowest-priority writer of the node journal: before every key it checks the high-water mark of the journal and stops there,
///     leaving the headroom above it to client writes and the follower apply. A refusal of the journal quota that slips through is caught as well; a
///     refused write changes neither memory nor journal, so the same key or entry is simply tried again by the next step.
///     </para>
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaStateSink : IReplicaStateSink
{
    private readonly ReplicaGroupAppliers _appliers;
    private readonly ReplicaGroupCommitters _committers;
    private readonly ReplicaGroupEntries _entries;
    private readonly IJournalCoordinator _journal;
    private readonly IRequestCache<StoredValue> _local;
    private readonly ISnapshotReadinessStatus _snapshots;
    private readonly ConcurrentDictionary<string, GroupWork> _work = new(StringComparer.Ordinal);

    /// <summary>Initializes a new instance of the <see cref="ReplicaStateSink" /> class.</summary>
    /// <param name="appliers">The appliers of the served groups, whose driver lease the sink takes and whose applied index it reseeds.</param>
    /// <param name="committers">The committers of the led groups; a group this node leads is never entered.</param>
    /// <param name="local">The local cache chain the follower apply writes through.</param>
    /// <param name="entries">The walk of the node entries by group.</param>
    /// <param name="journal">
    /// The node cache journal: its startup gate opens once local recovery has replayed the journal into memory, its durability barrier seals the transfer, and its
    /// high-water mark pauses it.
    /// </param>
    /// <param name="snapshots">The status of the snapshot service, which frees the journal.</param>
    internal ReplicaStateSink(
        ReplicaGroupAppliers appliers,
        ReplicaGroupCommitters committers,
        IRequestCache<StoredValue> local,
        ReplicaGroupEntries entries,
        IJournalCoordinator journal,
        ISnapshotReadinessStatus snapshots)
    {
        ArgumentNullException.ThrowIfNull(appliers);
        ArgumentNullException.ThrowIfNull(committers);
        ArgumentNullException.ThrowIfNull(local);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(snapshots);
        _appliers = appliers;
        _committers = committers;
        _local = local;
        _entries = entries;
        _journal = journal;
        _snapshots = snapshots;
    }

    /// <inheritdoc />
    public bool IsJournalBusy => _journal.AtHighWater;

    /// <inheritdoc />
    public bool IsSnapshotFailed => _snapshots.HasFatalFailure;

    /// <inheritdoc />
    public void AdoptCatalog(in GroupSnapshot snapshot) => _appliers.For(snapshot.GroupId).Catalog!.AdoptImage(in snapshot);

    /// <inheritdoc />
    /// <remarks>Waits for local recovery first: a journal replay that ran after the wipe could insert keys the wipe removed.</remarks>
    public async ValueTask<bool> EnterAsync(string groupId, CancellationToken cancellationToken)
    {
        if (_appliers.For(groupId).Catalog == null)
            await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);
        if (_committers.Leads(groupId))
            return false;

        var work = _work.GetOrAdd(groupId, static _ => new GroupWork());
        if (!await _appliers.For(groupId).DriverLease.TryLeadAsync(cancellationToken).ConfigureAwait(false))
            return false;

        work.Reset();
        if (_appliers.For(groupId).RangeParticipant is RangeParticipant participant)
        {
            work.Rebuild = participant.Work.Rebuild.Acquire();
            if (work.Rebuild == null)
            {
                _appliers.For(groupId).DriverLease.EndLeading();
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public void Leave(string groupId)
    {
        _work[groupId].Reset();
        _appliers.For(groupId).DriverLease.EndLeading();
    }

    /// <inheritdoc />
    public ValueTask<bool> PrepareRangeAsync(string groupId, CancellationToken token) =>
        _work[groupId].Install?.PrepareAsync(_appliers.PersistRangeSourceAsync, token) ?? ValueTask.FromResult(false);

    /// <inheritdoc />
    public void ResetAppliedTo(string groupId, ulong index) => _appliers.For(groupId).ResetTo(index);

    /// <inheritdoc />
    public async ValueTask<ReplicaStateTotals> SealAsync(string groupId, CancellationToken cancellationToken)
    {
        await _journal.AwaitDurabilityCommitAsync(cancellationToken).ConfigureAwait(false);
        return _work[groupId].Checksum.Totals;
    }

    /// <inheritdoc />
    public bool ValidatesCatalog(in GroupSnapshot snapshot) => _appliers.For(snapshot.GroupId).Catalog?.ValidatesImage(in snapshot) == true;

    /// <inheritdoc />
    public bool ValidatesData(in GroupSnapshot snapshot) => snapshot.CatalogImage.IsEmpty && snapshot.RangeImage.IsEmpty && _appliers.For(snapshot.GroupId).RangeCluster is null;

    /// <inheritdoc />
    public bool ValidatesRange(in GroupSnapshot snapshot)
    {
        if (!_work.TryGetValue(snapshot.GroupId, out var work))
            return false;

        // The ticket owns one immutable image. Snapshot equality includes the same memory slice,
        // applied position and voting configuration. Never exchange images during a partial wipe.
        if (work.Install is { } cached)
            return work.Baseline == snapshot && cached.IsCurrent();

        if (_appliers.For(snapshot.GroupId).RangeParticipant is not RangeParticipant participant || participant.ValidateInstall(in snapshot) is not { } install)
            return false;

        work.Baseline = snapshot;
        work.Install = install;
        return true;
    }

    /// <inheritdoc />
    /// <remarks>
    /// The token is checked before a key is taken from the walk, never between taking it and removing it. A key the journal refused to remove stays pending and is
    /// removed first by the next step, so no examined key is skipped.
    /// </remarks>
    public async ValueTask<ReplicaWipeStep> WipeStepAsync(string groupId, int maxExamined, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxExamined);
        var work = _work[groupId];
        if (work.Cursor == null)
        {
            if (work.Install != null && _appliers.For(groupId).RangeParticipant is RangeParticipant participant)
                participant.InvalidateForInstall();
            await _appliers.WaitForReplayEffectsAsync(cancellationToken).ConfigureAwait(false);
            work.Cursor = (work.Install?.WalkAsync(_entries) ?? _entries.EnumerateKeysAsync(groupId, CancellationToken.None)).GetAsyncEnumerator(CancellationToken.None);
        }

        // Never wait for other groups while holding our gate. Opposite snapshot installs can run concurrently.
        using var replay = await _appliers.For(groupId).ReplayEffectGate.LockAsync(cancellationToken).ConfigureAwait(false);
        var cursor = work.Cursor;
        for (var examined = 0; examined < maxExamined; examined++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (work.PendingKey is not { } pending)
            {
                if (!await cursor.MoveNextAsync().ConfigureAwait(false))
                {
                    work.Cursor = null;
                    return ReplicaWipeStep.Done;
                }

                pending = cursor.Current;
                work.PendingKey = pending;
            }
            else if (work.Install == null && !string.Equals(_entries.OwnerOf(pending.Namespace, pending.Key), groupId, StringComparison.Ordinal))
            {
                // A busy journal deferred this removal across a change of owner.
                work.PendingKey = null;
                continue;
            }

            if (_journal.AtHighWater || !await TryRemoveAsync(pending, work.Install).ConfigureAwait(false))
                return ReplicaWipeStep.JournalBusy;

            work.PendingKey = null;
        }

        return ReplicaWipeStep.More;
    }

    /// <inheritdoc />
    /// <exception cref="InvalidDataException">An entry belongs to another group, or does not decode; nothing of the batch is written for an entry of another group.</exception>
    /// <remarks>A busy journal defers validation until a retry can write; no entry is accepted or checksummed while busy.</remarks>
    public async ValueTask<int> WriteAsync(string groupId, ReadOnlyMemory<ReplicaStateEntry> entries, CancellationToken cancellationToken)
    {
        var work = _work[groupId];
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.IsEmpty || _journal.AtHighWater)
            return 0;

        // A target wipe must drain writes admitted under a previous catalog view before it replaces the interval.
        using var replay = await _appliers.For(groupId).ReplayEffectGate.LockAsync(cancellationToken).ConfigureAwait(false);
        var keys = ArrayPool<string>.Shared.Rent(entries.Length);
        try
        {
            EnsureOwnedBy(groupId, entries.Span, keys);

            for (var i = 0; i < entries.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_journal.AtHighWater)
                    return i;

                var item = entries.Span[i];
                var entry = Decode(in item, out var encodedLength);
                try
                {
                    await ReplicaCacheApplier.SetReplicaEntryAsync(_local, string.Empty, new CacheKey(item.CacheName, keys[i]), entry, encodedLength, CancellationToken.None)
                                             .ConfigureAwait(false);
                }
                catch (JournalCapacityExceededException)
                {
                    // The journal refused the frame before it reached the ring: neither the journal nor memory changed, so the next step writes the entry.
                    return i;
                }

                work.Checksum.Add(in item);
            }

            return entries.Length;
        }
        finally
        {
            ArrayPool<string>.Shared.Return(keys, true);
        }
    }

    /// <summary>Decodes the cache entry a transferred entry carries, with its absolute deadline.</summary>
    /// <param name="item">The transferred entry.</param>
    /// <param name="encodedLength">The journal-encoded length of the entry, or <see langword="null" /> when it is not known.</param>
    /// <returns>The entry to store.</returns>
    /// <exception cref="InvalidDataException">The payload does not decode or the deadline is out of range.</exception>
    private static NodeCacheEntry<StoredValue> Decode(in ReplicaStateEntry item, out int? encodedLength)
    {
        if (!WireBounds.IsUtcTicks(item.ExpiresUtcTicks))
            throw new InvalidDataException("A transferred entry names a deadline out of range.");

        var decoded = JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(item.Payload.Span, item.ExpiresUtcTicks, out var entry, out encodedLength);
        return decoded && entry != null ? entry : throw new InvalidDataException("A transferred entry payload is undecodable.");
    }

    /// <summary>Refuses a batch with an entry the locator does not assign to the group of the transfer, before anything is written.</summary>
    /// <param name="groupId">The group of the transfer.</param>
    /// <param name="entries">The batch.</param>
    /// <param name="keys">Receives the key of every entry as a string, in the order of the batch; it holds at least as many slots as the batch has entries.</param>
    /// <exception cref="InvalidDataException">An entry belongs to another group.</exception>
    private void EnsureOwnedBy(string groupId, ReadOnlySpan<ReplicaStateEntry> entries, string[] keys)
    {
        for (var i = 0; i < entries.Length; i++)
        {
            var key = Encoding.UTF8.GetString(entries[i].Key.Span);
            if (_work[groupId].Install is { } install)
            {
                key = WireReader.Utf8.GetString(entries[i].Key.Span);
                var entry = Decode(entries[i], out _);
                install.RequireWritable(new CacheKey(entries[i].CacheName, key), entry.ReplicaOrigin);
                keys[i] = key;
                continue;
            }

            var owner = _entries.OwnerOf(entries[i].CacheName, key);
            if (!string.Equals(owner, groupId, StringComparison.Ordinal))
                throw new InvalidDataException("A transferred entry belongs to another group.");

            keys[i] = key;
        }
    }

    /// <summary>Removes one key; a refusal of the journal quota leaves the key in place.</summary>
    /// <param name="current">The key to remove.</param>
    /// <param name="install">The physical owner and upper revision for a range snapshot.</param>
    /// <returns><see langword="true" /> when the key is removed; <see langword="false" /> when the journal refused the removal.</returns>
    private async ValueTask<bool> TryRemoveAsync(CacheKey current, RangeInstall? install)
    {
        try
        {
            if (install != null)
                await install.RemoveAsync(current).ConfigureAwait(false);
            else
                _ = await ReplicaCacheApplier.RemoveReplicaAsync(_local, string.Empty, current, CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch (JournalCapacityExceededException)
        {
            return false;
        }
    }

    /// <summary>What the sink keeps for one group between the calls of a transfer.</summary>
    private sealed class GroupWork
    {
        internal GroupSnapshot Baseline { get; set; }

        /// <summary>Gets the running checksum of the entries written.</summary>
        internal ReplicaStateChecksum Checksum { get; } = new();

        /// <summary>Gets or sets the walk over the keys of the group; <see langword="null" /> before the first wipe step and after the last.</summary>
        /// <remarks>The walk holds no unmanaged resources and owns no pooled buffers.</remarks>
        internal IAsyncEnumerator<CacheKey>? Cursor { get; set; }

        internal RangeInstall? Install { get; set; }

        /// <summary>Gets or sets the key taken from the walk whose removal the journal refused; the next wipe step removes it first.</summary>
        internal CacheKey? PendingKey { get; set; }

        internal IDisposable? Rebuild { get; set; }

        /// <summary>Forgets the walk, the pending key and the checksum.</summary>
        internal void Reset()
        {
            Baseline = default;
            Install = null;
            Cursor = null;
            PendingKey = null;
            Checksum.Reset();
            Rebuild?.Dispose();
            Rebuild = null;
        }
    }
}

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.App.Decorators;

internal sealed partial class JournalLoggingCacheDecorator<T>
{
    private enum Change
    {
        Set = 0,
        Add = 1,
        Update = 2,
        Touch = 3,
        Persist = 4,
        Delete = 5,
    }

    /// <summary>Only a queued owner accepts followers. The key queue detaches the prefix before projection.</summary>
    [Mutable]
    private sealed class Mutation : DurableMutationExecutor.IGroup<bool>
    {
        private const int MaxCalls = 128;
        private const int MaxBytes = 8 * 1024 * 1024;
        private readonly JournalLoggingCacheDecorator<T> _cache;
        private readonly Change _change;
        private int _additionalBytes;
        private int _count = 1;
        private NodeCacheEntry<T>? _effect;
        private Mutation? _next;
        private PreparedJournalEntryBase? _payload;
        private TaskCompletionSource<bool>? _reply;
        private Mutation _tail;

        internal Mutation(JournalLoggingCacheDecorator<T> cache, CacheKey key, Change change, CancellationToken token)
        {
            _cache = cache;
            Key = key;
            _change = change;
            Token = token;
            _tail = this;
        }

        Task<bool> DurableMutationExecutor.IGroup<bool>.Completion => _reply!.Task.WaitAsync(CancellationToken.None);

        int? DurableMutationExecutor.IGroup<bool>.EntryBound
        {
            get
            {
                var bound = 0;
                for (var item = this; item != null; item = item._next)
                {
                    if (item._change == Change.Delete)
                        continue;
                    if (item.Prepared == null)
                        return null;

                    bound = Math.Max(bound, item.Prepared.EncodedLength);
                }

                return bound;
            }
        }

        (int Lane, Task Predecessor)? DurableMutationExecutor.IGroup<bool>.SessionOrder => Request?.SessionOrder;

        internal bool Cancelled { get; private set; }

        internal NodeCacheEntry<T>? Entry { get; init; }

        internal CacheKey Key { get; }

        internal PreparedJournalEntryBase? Prepared { get; init; }

        internal PreparedJournalValue? PreparedValue { get; init; }

        internal ICacheRequestContext? Request { get; init; }

        internal bool Result { get; private set; }

        internal CancellationToken Token { get; }

        internal TimeSpan Ttl { get; init; }

        internal T? Value { get; init; }

        private int Bytes => Prepared?.EncodedLength ?? PreparedValue?.EncodedLength ?? 0;

        void DurableMutationExecutor.IGroup<bool>.Queued() => Request?.EnteredMutationQueue(Key);

        bool KeyedAsyncLock<CacheKey>.IWaiter.TryAppend(KeyedAsyncLock<CacheKey>.IWaiter next)
        {
            // A session follower carries an apply fence that an unrelated group must not absorb.
            if (next is not Mutation item || item._cache != _cache || item.Key != Key ||
                item.Request?.SessionOrder != null || Request?.SessionOrder != null ||
                _count >= MaxCalls || item.Bytes > MaxBytes - Bytes - _additionalBytes)
                return false;

            item._reply = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _tail._next = item;
            _tail = item;
            _additionalBytes += item.Bytes;
            _count++;
            return true;
        }

        internal static bool IsPlain(NodeCacheEntry<T> entry) =>
            !entry.ReplicaOrigin.IsKnown && entry.InheritedVersion == null && entry.ExpectedVersion == null && entry.PendingWrite == null;

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        internal static async ValueTask<bool> RunAsync(Mutation command, object? scope)
        {
            try
            {
                _ = await command._cache._executor.ExecuteAsync(
                    command.Key,
                    static (head, ct) => ValueTask.FromResult(head.Project(ct)),
                    new DurableMutationPipeline<Mutation, bool>(
                        command,
                        static (head, reservation) => head.Publish(reservation),
                        static (head, ct) => head.ApplyAsync(ct)),
                    command.Token,
                    scope: scope,
                    group: command).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                command.CompleteFollowers(error);
                if (command.Cancelled)
                    throw new OperationCanceledException(command.Token);
                throw;
            }

            command.CompleteFollowers(null);
            return command.Cancelled ? throw new OperationCanceledException(command.Token) : command.Result;
        }

        internal void Publish(WalReservation reservation)
        {
            if (_payload == null)
                reservation.PublishRemove(Key);
            else
                reservation.PublishPut(Key, new JournalPutPayload(_payload));

            if (_change == Change.Set && _next == null && Entry is { HasOptionalMetadata: false })
                Request?.JournalReady(Key, reservation.Lane);
        }

        internal async ValueTask<bool> ApplyAsync(CancellationToken token)
        {
            if (_effect == null)
                _ = await _cache._inner.RemoveAsync(string.Empty, Key, token).ConfigureAwait(false);
            else
                await _cache._inner.SetEntryAsync(string.Empty, Key, _effect, _payload!.EncodedLength, token).ConfigureAwait(false);
            return true;
        }

        internal void CompleteFollowers(Exception? error)
        {
            if (_reply != null)
                return;

            // Concurrent awaits on a shared commit error can accumulate other callers' stack frames.
            for (var item = _next; item != null; item = item._next)
            {
                if (item.Cancelled)
                    item._reply!.SetCanceled(item.Token);
                else if (error is SquirixException { Code: SquirixErrorCode.CommitOutcomeUnknown } unknown)
                    item._reply!.SetException(new SquirixException(unknown.Code, unknown.Error, unknown.Detail));
                else if (error != null)
                    item._reply!.SetException(error);
                else
                    item._reply!.SetResult(item.Result);
            }
        }

        internal DurableMutationCondition<bool> Project(CancellationToken token)
        {
            // Snapshot every cancellation decision before consulting the cache or evaluating any condition.
            for (var item = this; item != null; item = item._next)
                item.Cancelled = item.Token.IsCancellationRequested;

            var loaded = false;
            var changed = false;
            for (var item = this; item != null; item = item._next)
            {
                if (item.Cancelled)
                    continue;
                if (!loaded)
                    _effect = item.Initial(token);
                loaded = true;
                var now = item._change == Change.Set ? default : _cache.UtcNow;
                var current = _effect?.ExpiresUtc <= now ? null : _effect;
                if (item._change == Change.Delete)
                {
                    item.Result = current != null;
                    _effect = null;
                    _payload = null;
                    changed = true;
                    continue;
                }

                if (item.Decide(current, now) is not { } entry)
                    continue;
                item.Result = true;
                changed = true;
                _effect = entry;
                _payload = item.Encode(entry);
            }

            // Only the final effect occupies storage. The outer admission checks still run for each request.
            return changed ? DurableMutationCondition<bool>.Apply(ClaimEffect()) : DurableMutationCondition<bool>.Skip(false);
        }

        private JournalGrowth ClaimEffect() => _effect == null
            ? default
            : _cache.ReplacementAdmission?.ClaimSet(Key, _effect, _cache._rawReader) ?? default;

        private PreparedJournalEntryBase Encode(NodeCacheEntry<T> entry) =>
            Prepared ?? (PreparedValue is { } value ? PreparedJournalEntryBase.WithValue(entry, value) : JournalEntryPayload.PrepareEncode(entry));

        private NodeCacheEntry<T>? Initial(CancellationToken token) => _change == Change.Set ? null : _cache._rawReader.GetEntryRaw(Key, token);

        private NodeCacheEntry<T>? Decide(NodeCacheEntry<T>? current, DateTime now) => _change switch
        {
            Change.Set => Entry,
            Change.Add => current == null ? Entry : null,
            Change.Update when current != null => new NodeCacheEntry<T>(Value, current.Version, current.ExpiresUtc, tags: current.Tags),
            Change.Touch when current != null => new NodeCacheEntry<T>(current.Value, current.Version, JournalEntryExpirationMaterializer.NormalizeDeadline(now.SaturatedAdd(Ttl)), tags: current.Tags),
            Change.Persist when current?.ExpiresUtc != null => new NodeCacheEntry<T>(current.Value, current.Version, tags: current.Tags),
            _ => null,
        };
    }
}

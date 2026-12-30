using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Only a live reservation can publish a mutation, even while another producer owns the lane.</summary>
[Immutable]
public sealed class WalReservationPublicationTests : IsolatedStorageTestBase
{
    /// <summary>Neither a released nor a published reservation can append another effect.</summary>
    /// <param name="groupCommit">Whether to batch writes.</param>
    /// <param name="abort">Whether to release the first reservation without publishing it.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task StaleReservationCannotPublish(bool groupCommit, bool abort, CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, groupCommit, cancellationToken);
        var queue = journal.Journal.ReadyQueue;
        var key = CacheKey.Default("a");
        var payload = JournalEntryPayloadKit.EncodePut("a");
        var stale = await queue.TakeAsync(0, 1024, cancellationToken);
        if (abort)
        {
            stale.Abort();
        }
        else
        {
            stale.PublishPut(key, payload);
            _ = await stale.ApplyAsync(0, static (value, _) => ValueTask.FromResult(value));
        }

        var current = await queue.TakeAsync(0, 1024, cancellationToken);
        try
        {
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((stale, key, payload), static s => s.stale.PublishPut(s.key, s.payload));
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((stale, key), static s => s.stale.PublishRemove(s.key));
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((stale, key, payload), static s => s.stale.PublishPutWithEviction(s.key, s.payload, "b"));
            current.PublishPut(key, payload);
            _ = await current.ApplyAsync(0, static (value, _) => ValueTask.FromResult(value));
        }
        finally
        {
            if (current.IsTaken)
                current.Abort();
        }

        await journal.ShutdownAsync();
        _ = await Assert.That(journal.Journal.AppendedOps).IsEqualTo(abort ? 1L : 2L);
        _ = await Assert.That(journal.Recover(string.Empty, 0, cancellationToken)).IsEqualTo(key.ToString());
    }
}

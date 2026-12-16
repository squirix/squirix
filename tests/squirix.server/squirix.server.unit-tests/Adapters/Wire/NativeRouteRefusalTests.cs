using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Errors;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Adapters.Wire;

/// <summary>Checks the response contract for direct-routing failures visible at native dispatch.</summary>
public sealed class NativeRouteRefusalTests : IsolatedStorageTestBase
{
    /// <summary>The leader hint and its term travel together only for printable ASCII identifiers.</summary>
    /// <param name="leader">The advertised identifier.</param>
    /// <param name="expected">Whether both trailers should be present.</param>
    [Test]
    [Arguments(" ~", true)]
    [Arguments("node-1", true)]
    [Arguments("", false)]
    [Arguments("n\u001F1", false)]
    [Arguments("node\u007F", false)]
    [Arguments("\u0080node", false)]
    public async Task LeaderHintRequiresPrintableAscii(string leader, bool expected)
    {
        var failure = StaleOwnerFailure.Create(leader, "self", 7);
        _ = await Assert.That(failure.FindTrailer(StaleOwnerMarkers.LeaderNodeIdMetadataKey)).IsEqualTo(expected ? leader : null);
        _ = await Assert.That(failure.FindTrailer(StaleOwnerMarkers.LeaderTermMetadataKey)).IsEqualTo(expected ? "7" : null);
    }

    /// <summary>The same pending detail without proof of a pre-append refusal cannot authorize a SET retry.</summary>
    /// <param name="beforeAppend">Whether the clock check refused the write before append.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ClockRetryRequiresPreAppendEvidence(bool beforeAppend, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, token);
        var harness = new FusedWriteHarness(Dir, journal);
        var failure = new ServerCallException(FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail) { RefusedBeforeAppend = beforeAppend };
        var gate = IBackpressureGate.Mock(MockBehavior.Strict);
        _ = gate.AcquireAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>()).Throws(failure);
        var admission = new CacheRequestAdmission(gate.Object, SharedClientIdResolver.Instance);
        var dispatcher = new CacheRequestDispatcher(harness.Adapter, admission, new ServerCallCorrelation(NullLogger<ServerCallCorrelation>.Instance, "node-a"));
        var request = new SetEntryAsyncRequest
        {
            OperationId = RpcOperationIdentity.New(),
            CacheName = FusedWriteHarness.CacheName,
            Key = FusedWriteHarness.Key,
            Entry = new CacheEntryWire { Value = CacheValue.FromOwnedBinary([1]), Expiration = TimeSpan.FromMinutes(20) },
        };
        var call = new CacheRequestContext
        {
            Path = "/direct",
            RequestAborted = token,
            DirectCall = new ClusterDirectCall { Operation = BinaryOperation.SetEntry, Hint = new ClusterDirectHint("group", 1, 6) },
        };
        var context = new CacheRequestDispatcher.Request(call, null, Task.CompletedTask);
        var executed = dispatcher.ExecuteAsync(BinaryOperation.SetEntry, request.ToByteArray(), in context).AsTask();
        if (beforeAppend)
        {
            var replied = await executed;
            _ = await Assert.That(replied.Status).IsEqualTo(FrameStatus.Unavailable);
            var error = await Assert.That(replied.Payload).IsTypeOf<BinaryCallError>();
            _ = await Assert.That(error!.Detail).IsEqualTo(ClusterNativeRedirect.ExpiryNotStarted);
        }
        else
        {
            var actual = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(executed, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(actual.Message).IsEqualTo(ServerOpContract.ExpirationPendingDetail);
        }
    }

    /// <summary>Only a definite stale leader refusal gives a direct caller permission to refresh and retry.</summary>
    /// <param name="stale">Whether the request was refused before execution.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RefreshRequiresDefinitePreAppendRefusal(bool stale, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, token);
        var harness = new FusedWriteHarness(Dir, journal);
        var failure = stale
            ? StaleOwnerFailure.Create("node-b", "node-a", 7)
            : new ServerCallException(FrameStatus.Unavailable, ServerOpContract.CommitOutcomeUnknownDetail);
        var gate = IBackpressureGate.Mock(MockBehavior.Strict);
        _ = gate.AcquireAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Throws(failure);
        var admission = new CacheRequestAdmission(gate.Object, SharedClientIdResolver.Instance);
        var dispatcher = new CacheRequestDispatcher(harness.Adapter, admission, new ServerCallCorrelation(NullLogger<ServerCallCorrelation>.Instance, "node-a"));
        var request = new GetValueAsyncRequest { CacheName = FusedWriteHarness.CacheName, Key = FusedWriteHarness.Key };
        var call = new CacheRequestContext
        {
            Path = "/direct",
            RequestAborted = token,
            DirectCall = new ClusterDirectCall { Operation = BinaryOperation.GetValue, Hint = new ClusterDirectHint("group", 1, 6) },
        };
        var context = new CacheRequestDispatcher.Request(call, null, Task.CompletedTask);
        var executed = dispatcher.ExecuteAsync(BinaryOperation.GetValue, request.ToByteArray(), in context).AsTask();

        if (stale)
        {
            var replied = await executed;
            _ = await Assert.That(replied.Status).IsEqualTo(FrameStatus.Unavailable);
            var error = await Assert.That(replied.Payload).IsTypeOf<BinaryCallError>();
            _ = await Assert.That(error!.Detail).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        }
        else
        {
            var actual = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(executed, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(actual.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
        }
    }
}

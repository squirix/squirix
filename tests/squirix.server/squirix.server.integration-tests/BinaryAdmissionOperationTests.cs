using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Checks the admission labels observed at the public binary endpoint.</summary>
public sealed class BinaryAdmissionOperationTests : NodeIntegrationTestBase
{
    /// <summary>The admitted call carries its deadline and the enclosing trace ends after the call.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    public async Task AdmittedRequestCarriesDeadline(CancellationToken cancellationToken)
    {
        var marker = new object();
        var after = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, ActivitySourceHolder.SourceName, StringComparison.Ordinal),
            Sample = static (ref _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (ReferenceEquals(activity.GetCustomProperty(nameof(AdmittedRequestCarriesDeadline)), marker))
                    after.SetResult();
            },
        };
        ActivitySource.AddActivityListener(listener);
        var inside = new TaskCompletionSource<ServerDeadlineBudget?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new IntegrationStartOptions
        {
            ServicesConfigure = services => services.AddSingleton(
                new BinaryCallObserver(call =>
                {
                    Activity.Current!.SetCustomProperty(nameof(AdmittedRequestCarriesDeadline), marker);
                    inside.SetResult(call.Deadline);
                })),
        };
        const string node = "dispatch-deadline";
        await using var cluster = await StartClusterAsync(node, options, cancellationToken);
        using var channel = CreateBinaryChannel(cluster[node].Uri);
        var response = await channel.ExchangeAsync(
            BinaryOperation.GetValue,
            new GetValueAsyncRequest { CacheName = "default", Key = "missing" },
            GetValueAsyncResponse.Parser,
            null,
            cancellationToken);

        _ = await Assert.That(response.Found).IsFalse();
        _ = await Assert.That(await inside.Task.WaitAsync(cancellationToken)).IsNotNull();
        await after.Task.WaitAsync(cancellationToken);
    }

    /// <summary>Each wire operation reaches the gate under its established logical name.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    public async Task BinaryRequestsUseStableAdmissionLabels(CancellationToken cancellationToken)
    {
        const string node = "operation-labels";
        var options = new IntegrationStartOptions
        {
            ServicesConfigure = static services => services.AddSingleton<IBackpressureGate>(new RejectingGate()),
        };
        await using var cluster = await StartClusterAsync(node, options, cancellationToken);
        using var channel = CreateBinaryChannel(cluster[node].Uri);
        (BinaryOperation Op, WireMessage Request, string Label)[] cases =
        [
            (BinaryOperation.SetEntry, new SetEntryAsyncRequest(), "set"),
            (BinaryOperation.GetEntry, new GetEntryAsyncRequest(), "get_entry"),
            (BinaryOperation.GetValue, new GetValueAsyncRequest(), "get"),
            (BinaryOperation.Remove, new RemoveAsyncRequest(), "remove"),
            (BinaryOperation.TryAddEntry, new TryAddEntryAsyncRequest(), "try_add"),
            (BinaryOperation.Touch, new TouchAsyncRequest(), "touch"),
            (BinaryOperation.RemoveExpiration, new RemoveExpirationAsyncRequest(), "remove_expiration"),
            (BinaryOperation.Update, new UpdateAsyncRequest(), "update"),
            (BinaryOperation.GetExpiration, new GetExpirationAsyncRequest(), "get_entry"),
            (BinaryOperation.GetOrAdd, new GetOrAddAsyncRequest(), "get_or_add"),
            (BinaryOperation.SetDistributed, new SetDistributedAsyncRequest(), "set"),
            (BinaryOperation.GetDistributed, new GetDistributedAsyncRequest(), "get"),
            (BinaryOperation.RefreshDistributed, new RefreshDistributedAsyncRequest(), "touch"),
        ];
        foreach (var (operation, request, label) in cases)
        {
            var call = channel.ExchangeAsync(operation, request, SetAsyncResponse.Parser, null, cancellationToken);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.ResourceExhausted);
            _ = await Assert.That(error.Message).Contains($"(cache/{label})");
        }
    }

    /// <summary>A flow captured by an admitted request loses its grant before the response reaches the client.</summary>
    /// <param name="cancellationToken">Test cancellation token.</param>
    [Test]
    public async Task CompletedRequestRevokesInheritedGrant(CancellationToken cancellationToken)
    {
        const string node = "inherited-admission";
        var observed = new TaskCompletionSource<(CacheRequestContext Call, bool Admitted)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new IntegrationStartOptions
        {
            ServicesConfigure = services => services.AddSingleton(provider =>
            {
                var gate = provider.GetRequiredService<IBackpressureGate>();
                return new BinaryCallObserver(context => observed.SetResult((context, context.IsAdmitted(gate))));
            }),
        };
        await using var cluster = await StartClusterAsync(node, options, cancellationToken);
        var host = cluster[node];
        using var channel = CreateBinaryChannel(host.Uri);
        var read = await channel.ExchangeAsync(
            BinaryOperation.GetValue,
            new GetValueAsyncRequest { CacheName = "default", Key = "missing" },
            GetValueAsyncResponse.Parser,
            null,
            cancellationToken);
        _ = await Assert.That(read.Found).IsFalse();
        var (call, admitted) = await observed.Task.WaitAsync(cancellationToken);
        _ = await Assert.That(admitted).IsTrue();
        var hostGate = host.GetRequiredService<IBackpressureGate>();
        _ = await Assert.That(call.IsAdmitted(hostGate)).IsFalse();
    }

    /// <summary>The direct wire response identifies definite rejections without changing ambiguous or legacy errors.</summary>
    /// <param name="direct">Whether the request uses a direct cluster envelope.</param>
    /// <param name="unknown">Whether the operation reports an unconfirmed mutation.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    public async Task DirectRefusalRetainsOutcomeBoundary(bool direct, bool unknown, CancellationToken token)
    {
        const string node = "admission-refusal";
        Exception rejection = unknown ? ServerOpContract.CommitOutcomeUnknown() : ServerOpContract.NoLeaderAuthority();
        var options = new IntegrationStartOptions
        {
            ServicesConfigure = services => services.AddSingleton(new BinaryCallObserver(_ => throw rejection)),
        };
        await using var cluster = await StartClusterAsync(node, options, token);
        using var channel = CreateBinaryChannel(cluster[node].Uri);
        var write = new SetEntryAsyncRequest { CacheName = "default", Key = "k", Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "value" } } };
        WireMessage payload = direct
            ? new ClusterDirectCall
            {
                Operation = BinaryOperation.SetEntry,
                Hint = new ClusterDirectHint("0123456789abcdef0123456789abcdef", 1, 2)
                {
                    Range = new NativeRangeStamp(Guid.NewGuid(), Guid.NewGuid(), 1, Guid.Empty, RangePartitioner.Hash(write.Key)),
                },
                PayloadMessage = write,
            }
            : write;
        var operation = direct ? BinaryOperation.ClusterCall : BinaryOperation.SetEntry;
        var call = channel.ExchangeAsync(operation, payload, SetAsyncResponse.Parser, null, token);

        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        var expected = unknown ? ServerOpContract.CommitOutcomeUnknownDetail : ExpectedRefusal(direct);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(error.Message).IsEqualTo(expected);
    }

    private static string ExpectedRefusal(bool direct) =>
        direct ? ClusterNativeRedirect.RouteUnavailable : ServerOpContract.NoLeaderAuthorityDetail;

    private sealed class RejectingGate : IBackpressureGate
    {
        public ValueTask<(Decision Decision, Lease Lease)> AcquireAsync(string transport, string operation, string clientId, CancellationToken cancellationToken) =>
            ValueTask.FromResult((Decision.Rejected($"{transport}/{operation}"), default(Lease)));
    }
}

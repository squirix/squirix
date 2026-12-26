using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Register workloads distinguish definite refusals, ambiguous failures and unexpected faults.</summary>
public sealed class RegisterWorkloadTests
{
    private static readonly string[] Keys = ["k"];

    /// <summary>A definitely refused SDK write cannot explain a later observation of that value.</summary>
    /// <param name="code">Response status.</param>
    /// <param name="detail">Response detail.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(CacheTransportStatusCode.Unavailable, RegisterCapture.OwnerUnreachable)]
    [Arguments(CacheTransportStatusCode.Unavailable, RegisterCapture.Retry)]
    [Arguments(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.NoWriteMajority)]
    [Arguments(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.NoLeaderAuthority)]
    [Arguments(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.LeaderChanged)]
    [Arguments(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.WindowRefused)]
    [Arguments(CacheTransportStatusCode.ResourceExhausted, "Server is overloaded (replica_apply_pending).")]
    public async Task RefusedSdkWriteCannotExplainRead(CacheTransportStatusCode code, string detail, CancellationToken token)
    {
        var (history, sent) = await RegisterCapture.RecordRefusalAsync(code, detail, Keys[0], token);
        var write = history.Snapshot().Writes[0];
        _ = await Assert.That(write.Stamp.Operation).IsEqualTo(sent);
        _ = await Assert.That(write.Stamp.Refused).IsTrue();
        _ = await Assert.That(history.Check(token)).IsNotEmpty();
    }

    /// <summary>Neither an unavailable response nor a matching status alone proves a window refusal.</summary>
    [Test]
    public async Task WindowRefusalRequiresExactStatus()
    {
        var wrongCode = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.WindowRefused));
        var wrongDetail = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "unknown"));
        _ = await Assert.That(RegisterAttempt.Refusal(wrongCode)).IsFalse();
        _ = await Assert.That(RegisterAttempt.Refusal(wrongDetail)).IsFalse();
    }

    /// <summary>A failed leader log cannot settle an earlier lost reply for the same operation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task MajorityRefusalKeepsEarlierUncertainty(CancellationToken token)
    {
        var (history, sent) = await RegisterCapture.RecordRefusalAsync(
            CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.NoWriteMajority, Keys[0], token, true);
        var write = history.Snapshot().Writes[0];
        _ = await Assert.That(write.Attempts.Length).IsEqualTo(2);
        _ = await Assert.That(write.Attempts[0].Operation).IsEqualTo(sent);
        _ = await Assert.That(write.Attempts[0].Outcome).IsEqualTo("info");
        _ = await Assert.That(write.Attempts[1].Operation).IsEqualTo(sent);
        _ = await Assert.That(write.Attempts[1].Outcome).IsEqualTo("fail");
        _ = await Assert.That(write.Attempts[1].Error).IsEqualTo(ClusterNativeRedirect.NoWriteMajority);
        _ = await Assert.That(write.Stamp.Refused).IsFalse();
        _ = await Assert.That(history.AmbiguousWrites).IsEqualTo(1);
    }

    /// <summary>A refused retry gives no verdict about the earlier lost reply.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WindowRefusalKeepsEarlierUncertainty(CancellationToken token)
    {
        var (history, sent) = await RegisterCapture.RecordRefusalAsync(
            CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.WindowRefused, Keys[0], token, true);
        var write = history.Snapshot().Writes[0];
        _ = await Assert.That(write.Attempts.Length).IsEqualTo(2);
        _ = await Assert.That(write.Attempts[0].Operation).IsEqualTo(sent);
        _ = await Assert.That(write.Attempts[0].Outcome).IsEqualTo("info");
        _ = await Assert.That(write.Attempts[1].Outcome).IsEqualTo("fail");
        _ = await Assert.That(write.Attempts[1].Error).IsEqualTo(ClusterNativeRedirect.WindowRefused);
        _ = await Assert.That(write.Stamp.Refused).IsFalse();
        _ = await Assert.That(history.AmbiguousWrites).IsEqualTo(1);
    }

    /// <summary>Unexpected RPC errors terminate the run before it can qualify an incomplete history.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task UnexpectedRpcFailureEndsWorkload(CancellationToken token)
    {
        var writer = ICache<long>.Mock(MockBehavior.Strict);
        var failure = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.PermissionDenied, "denied"));
        _ = writer.SetAsync(Arg.Any<string>(), Arg.Any<long>(), Arg.Any<CacheEntryOptions?>(), Arg.Any<CancellationToken>())
            .ReturnsAsync((_, _, _, _) => Task.FromException(failure));
        var workload = new RegisterWorkload(writer.Object, writer.Object, Keys);
        var error = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(workload.RunAsync(1, 0, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.PermissionDenied);
    }

    /// <summary>
    /// A write that fails with an RPC status or an unknown commit outcome is recorded as ambiguous and the writer goes on; a read that fails
    /// with an RPC status is counted as failed.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallFailuresAreRecorded(CancellationToken cancellationToken)
    {
        var writer = ICache<long>.Mock(MockBehavior.Strict);
        _ = writer.SetAsync(Arg.Any<string>(), Arg.Any<long>(), Arg.Any<CacheEntryOptions?>(), Arg.Any<CancellationToken>())
                  .ReturnsAsync(static (_, value, _, _) => value switch
                  {
                      1L => Task.FromException(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "down"))),
                      2L => Task.FromException(new CommitOutcomeUnknownException("unknown")),
                      _ => Task.CompletedTask,
                  });
        var reads = 0;
        var reader = ICache<long>.Mock(MockBehavior.Strict);
        _ = reader.GetValueAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
                  .ReturnsAsync((_, _) => Interlocked.Increment(ref reads) == 1
                      ? Task.FromException<CacheValueResult<long>>(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DeadlineExceeded, "slow")))
                      : Task.FromResult(new CacheValueResult<long>(false, 0L)));
        var workload = new RegisterWorkload(writer.Object, reader.Object, Keys);

        await workload.RunAsync(3, 2, cancellationToken);

        _ = await Assert.That((workload.History.AmbiguousWrites, workload.History.FailedReads)).IsEqualTo((2, 1));
        _ = await Assert.That(workload.History.Summary()).IsEqualTo("1 acknowledged and 2 failed writes, 1 successful and 1 failed reads");
    }

    /// <summary>A write that fails with any other exception ends the workload with that exception.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OtherWriteFailureEndsWorkload(CancellationToken cancellationToken)
    {
        var writer = ICache<long>.Mock(MockBehavior.Strict);
        _ = writer.SetAsync(Arg.Any<string>(), Arg.Any<long>(), Arg.Any<CacheEntryOptions?>(), Arg.Any<CancellationToken>())
                  .ReturnsAsync(static (_, _, _, _) => Task.FromException(new InvalidOperationException("bug")));
        var workload = new RegisterWorkload(writer.Object, ICache<long>.Mock(MockBehavior.Strict).Object, Keys);

        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(workload.RunAsync(1, 0, cancellationToken), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(failure.Message).IsEqualTo("bug");
        _ = await Assert.That(workload.History.Summary()).IsEqualTo("0 acknowledged and 1 failed writes, 0 successful and 0 failed reads");
        _ = await Assert.That(workload.History.Snapshot().Writes[0].Acked).IsFalse();
    }

    /// <summary>A workload bounded by a task runs until the task completes, then the given number of operations per writer and reader.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RunsUntilTaskThenTail(CancellationToken cancellationToken)
    {
        var until = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writer = ICache<long>.Mock(MockBehavior.Strict);
        _ = writer.SetAsync(Arg.Any<string>(), Arg.Any<long>(), Arg.Any<CacheEntryOptions?>(), Arg.Any<CancellationToken>())
                  .ReturnsAsync((_, value, _, _) =>
                  {
                      if (value == 3L)
                          until.SetResult();

                      return Task.CompletedTask;
                  });
        var reader = ICache<long>.Mock(MockBehavior.Strict);
        _ = reader.GetValueAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).ReturnsAsync(Task.FromResult(new CacheValueResult<long>(false, 0L)));
        var workload = new RegisterWorkload(writer.Object, reader.Object, Keys);

        await workload.RunUntilAsync(until.Task, 2, cancellationToken);

        _ = await Assert.That(workload.History.Summary()).StartsWith("5 acknowledged and 0 failed writes", StringComparison.Ordinal);
    }

    /// <summary>A read that fails with any other exception ends the workload with that exception.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OtherReadFailureEndsWorkload(CancellationToken cancellationToken)
    {
        var reader = ICache<long>.Mock(MockBehavior.Strict);
        _ = reader.GetValueAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
                  .ReturnsAsync(static (_, _) => Task.FromException<CacheValueResult<long>>(new InvalidOperationException("bug")));
        var workload = new RegisterWorkload(ICache<long>.Mock(MockBehavior.Strict).Object, reader.Object, Keys);

        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(workload.RunAsync(0, 1, cancellationToken), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(failure.Message).IsEqualTo("bug");
        _ = await Assert.That(workload.History.FailedReads).IsEqualTo(1);
        _ = await Assert.That(workload.History.Snapshot().FailedCalls[0].Key).IsEqualTo(Keys[0]);
    }
}

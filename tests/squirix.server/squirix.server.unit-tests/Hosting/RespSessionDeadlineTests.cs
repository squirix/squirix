using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Networking.Resp;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks command ownership of the RESP session timer.</summary>
public sealed class RespSessionDeadlineTests
{
    /// <summary>A previous wake-up must respect the following command's full budget.</summary>
    [Test]
    public async Task PreviousAlarmHonorsNextCommandBudget()
    {
        var clock = new FakeTimeProvider();
        using var deadlines = new SessionDeadline(clock, TimeSpan.FromSeconds(5), CancellationToken.None);
        using var first = deadlines.Begin();
        var firstToken = first.Token;
        clock.Advance(TimeSpan.FromSeconds(4));
        first.Dispose();
        using var next = deadlines.Begin();
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(next.IsCancellationRequested).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(4));
        _ = await Assert.That(next.IsCancellationRequested).IsTrue();
        _ = await Assert.That(firstToken.IsCancellationRequested).IsFalse();
    }

    /// <summary>An expired command can release itself from its callback without affecting the next command.</summary>
    /// <param name="cancellationToken">Cancels the wait for the callback.</param>
    [Test]
    public async Task CallbackCanReleaseExpiredCommand(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider();
        using var deadlines = new SessionDeadline(clock, TimeSpan.FromSeconds(5), CancellationToken.None);
        using var first = deadlines.Begin();
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var registration = first.Token.Register(() =>
        {
            first.Dispose();
            completed.SetResult();
        });

        clock.Advance(TimeSpan.FromSeconds(5));
        await completed.Task.WaitAsync(cancellationToken);
        using var next = deadlines.Begin();
        _ = await Assert.That(next.IsCancellationRequested).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(5));
        _ = await Assert.That(next.IsCancellationRequested).IsTrue();
    }

    /// <summary>Disconnect cancels the active command after an idle timer has fired.</summary>
    [Test]
    public async Task DisconnectCancelsActiveCommand()
    {
        var clock = new FakeTimeProvider();
        using var connection = new CancellationTokenSource();
        using var deadlines = new SessionDeadline(clock, TimeSpan.FromSeconds(5), connection.Token);
        using var first = deadlines.Begin();
        var firstToken = first.Token;
        first.Dispose();
        clock.Advance(TimeSpan.FromSeconds(10));
        using var next = deadlines.Begin();
        _ = await Assert.That(next.IsCancellationRequested).IsFalse();
        await connection.CancelAsync();
        _ = await Assert.That(next.IsCancellationRequested).IsTrue();
        _ = await Assert.That(firstToken.IsCancellationRequested).IsFalse();
    }
}

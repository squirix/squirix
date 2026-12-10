using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies measurement retries only explicit slot refusals.</summary>
public sealed class DynamicRespSamplingTests
{
    /// <summary>Counts a definite refusal before the successful sample.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task DefiniteRefusalIsCountedBeforeSuccess(CancellationToken token)
    {
        var command = new Command(RedisErrorKind.TryAgain, "TRYAGAIN Slot transfer or election in progress");
        var (_, refusals) = await DynamicRespHandoff.MeasureCommandAsync(command, static (state, _) => state.ExecuteAsync(), token);

        _ = await Assert.That((refusals, command.Calls)).IsEqualTo((1, 2));
    }

    /// <summary>Reports an ambiguous write without issuing another command.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task UnknownWriteOutcomeIsNeverRepeated(CancellationToken token)
    {
        const string detail = "ERR commit outcome unknown";
        var command = new Command(RedisErrorKind.UnknownError, detail);
        var sample = DynamicRespHandoff.MeasureCommandAsync(command, static (state, _) => state.ExecuteAsync(), token);

        var failure = await NodeAsyncAssert.ThrowsAsync<RedisServerException>(sample, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((failure.Message, command.Calls)).IsEqualTo((detail, 1));
    }

    private sealed class Command
    {
        private readonly RedisErrorKind _kind;
        private readonly string _message;

        internal Command(RedisErrorKind kind, string message)
        {
            _kind = kind;
            _message = message;
        }

        internal int Calls { get; private set; }

        internal Task ExecuteAsync() => ++Calls == 1
            ? Task.FromException(new RedisServerException(_kind, CommandFlags.None, _message))
            : Task.CompletedTask;
    }
}

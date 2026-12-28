using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.UnitTests.Support;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Adapters.Wire;

internal static class RerouteAttempts
{
    internal const string First = "node-b";
    internal const string Group = "node-g";
    internal const string Other = "node-d";
    internal const string Second = "node-c";
    internal const string Self = "node-a";

    internal static readonly TimeSpan LeaderWait = TimeSpan.FromSeconds(2);

    /// <summary>Creates the router of this node over a table, for a call that is or is not a trusted internal owner RPC.</summary>
    /// <param name="table">The leader table.</param>
    /// <param name="internalCall">Whether the call is a trusted internal owner RPC.</param>
    /// <param name="clock">The clock of the deadline.</param>
    /// <returns>The router.</returns>
    internal static OwnerRouter CreateRouter(IGroupLeaderTable table, bool internalCall, TimeProvider clock)
    {
        var ownership = INodeOwnershipResolver.Mock(MockBehavior.Strict);
        _ = ownership.SelfNodeId.Returns(Self);
        _ = ownership.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns(Group);
        var invocation = IRemoteInvocationState.Mock(MockBehavior.Strict);
        _ = invocation.IsInternalOwnerInvocation.Returns(internalCall);
        return new OwnerRouter(ownership.Object, invocation.Object, RingAgreements.Create(), table, LeaderWait, clock, OwnerRouters.Locator(Self, First, Second, Other, Group));
    }

    /// <summary>Records each attempt and fails the attempts in order with the configured failures; later attempts answer with their target.</summary>
    [Mutable]
    internal sealed class Attempts
    {
        internal const string Local = "local";

        private readonly Queue<ServerCallException> _failures;

        internal Attempts(params ReadOnlySpan<ServerCallException> failures)
        {
            _failures = new Queue<ServerCallException>(failures.Length);
            foreach (var failure in failures)
                _failures.Enqueue(failure);
        }

        internal Action? OnAttempt { get; init; }

        /// <summary>Gets the budget left at each attempt, as the attempt sees it; <see langword="null" /> without a deadline.</summary>
        internal List<TimeSpan?> Remaining { get; } = [];

        internal List<string> Targets { get; } = [];

        internal Task<string> RunAsync(OwnerRouter router, ServerDeadlineBudget? deadline = null) => RunUntilCanceledAsync(router, CancellationToken.None, deadline);

        internal Task<string> RunUntilCanceledAsync(OwnerRouter router, CancellationToken cancellationToken, ServerDeadlineBudget? deadline = null) => router.ExecuteAsync(
            "cache",
            "key",
            (Attempts: this, Deadline: deadline),
            static (s, target, budget, _) => s.Attempts.RecordAsync(target, budget),
            static (s, _) => new ValueTask<string>(s.Attempts.RecordAsync(Local, s.Deadline)),
            cancellationToken,
            (deadline, null)).AsTask();

        private Task<string> RecordAsync(string target, ServerDeadlineBudget? budget)
        {
            Targets.Add(target);
            Remaining.Add(budget?.Remaining);
            OnAttempt?.Invoke();
            return _failures.TryDequeue(out var failure) ? Task.FromException<string>(failure) : Task.FromResult(target);
        }
    }
}

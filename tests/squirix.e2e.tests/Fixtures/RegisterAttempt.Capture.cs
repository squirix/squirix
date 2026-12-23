using System;
using Squirix.Internal;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.E2ETests.Fixtures;

internal readonly partial record struct RegisterAttempt
{
    internal static RegisterAttempt Capture(int number, in SetAttempt attempt)
    {
        var failure = attempt.Failure;
        var outcome = failure switch
        {
            null => "ok",
            SquirixTransportException { FailedBeforeSubmission: true } => "unsent",
            SquirixTransportException error when Refusal(error) => "fail",
            _ => "info",
        };
        var code = failure is SquirixTransportException transport ? Enum.GetName(transport.StatusCode) ?? $"{transport.StatusCode:D}" : failure?.GetType().Name;
        return new(number, attempt.Cache, attempt.Key, attempt.Operation, attempt.Endpoint, attempt.Group, attempt.Term, attempt.Epoch, attempt.Asking, attempt.Start, attempt.End, outcome, code);
    }

    internal static bool Refusal(SquirixTransportException error) =>
        error.Status.IsRouteRefusal || error.Status.IsClockRefusal ||
        error.StatusCode == CacheTransportStatusCode.ResourceExhausted ||
        (error.StatusCode == CacheTransportStatusCode.Unavailable &&
         (string.Equals(error.Status.Detail, ClusterNativeRedirect.Retry, StringComparison.Ordinal) ||
          string.Equals(error.Status.Detail, Frames.OwnerUnreachableDetail, StringComparison.Ordinal)));
}

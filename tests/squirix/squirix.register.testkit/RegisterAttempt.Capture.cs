using System;
using Squirix.Internal;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.RegisterTestKit;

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
        var code = failure switch
        {
            SquirixTransportException { Status.IsWindowRefusal: true } => ClusterNativeRedirect.WindowRefused,
            SquirixTransportException { Status.IsAuthorityRefusal: true } refusal => refusal.Status.Detail,
            SquirixTransportException { StatusCode: CacheTransportStatusCode.Unavailable } error when string.Equals(
                error.Status.Detail,
                CommitOutcomeUnknownException.StableDetail,
                StringComparison.Ordinal) => CommitOutcomeUnknownException.StableDetail,
            SquirixTransportException transport => Enum.GetName(transport.StatusCode) ?? $"{transport.StatusCode:D}",
            Exception other => other.GetType().Name,
            null => null,
        };
        return new RegisterAttempt(
            number,
            attempt.Cache,
            attempt.Key,
            attempt.Operation,
            attempt.Endpoint,
            attempt.Group,
            attempt.Term,
            attempt.Epoch,
            attempt.Asking,
            attempt.Start,
            attempt.End,
            outcome,
            code);
    }

    internal static bool Refusal(SquirixTransportException error) => error.Status.IsRouteRefusal || error.Status.IsClockRefusal || error.Status.IsWindowRefusal ||
                                                                     error.Status.IsAuthorityRefusal || error.StatusCode == CacheTransportStatusCode.ResourceExhausted ||
                                                                     (error.StatusCode == CacheTransportStatusCode.Unavailable &&
                                                                      (string.Equals(error.Status.Detail, ClusterNativeRedirect.Retry, StringComparison.Ordinal) || string.Equals(
                                                                          error.Status.Detail,
                                                                          Frames.OwnerUnreachableDetail,
                                                                          StringComparison.Ordinal)));
}

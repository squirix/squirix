using System;
using System.IO;
using Squirix.Internal;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.E2ETests.Fixtures;

/// <summary>One SDK transport invocation for a captured SET. Discovery failures can precede every invocation.</summary>
internal readonly record struct RegisterAttempt(
    int Number, string Cache, string Key, string Operation, string Endpoint, string? Group, ulong? Term, ulong? Epoch,
    bool Asking, long Start, long End, string Outcome, string? Error)
{
    internal static RegisterAttempt Capture(int number, SetAttempt attempt)
    {
        var failure = attempt.Failure;
        var outcome = failure switch
        {
            null => "ok",
            SquirixTransportException { FailedBeforeSubmission: true } => "unsent",
            SquirixTransportException error when Refusal(error) => "fail",
            _ => "info",
        };
        var code = failure is SquirixTransportException transport ? transport.StatusCode.ToString() : failure?.GetType().Name;
        return new(number, attempt.Cache, attempt.Key, attempt.Operation, attempt.Endpoint, attempt.Group, attempt.Term,
            attempt.Epoch, attempt.Asking, attempt.Start, attempt.End, outcome, code);
    }

    internal static bool Refusal(SquirixTransportException error) =>
        error.Status.IsRouteRefusal || error.Status.IsClockRefusal ||
        error.StatusCode == CacheTransportStatusCode.ResourceExhausted ||
        (error.StatusCode == CacheTransportStatusCode.Unavailable &&
         (error.Status.Detail == ClusterNativeRedirect.Retry || error.Status.Detail == Frames.OwnerUnreachableDetail));

    internal static void Validate(string cache, RegisterWrite write)
    {
        var attempts = write.Attempts;
        if (attempts.IsDefault || (write.Acked && attempts.IsEmpty))
            throw new InvalidDataException("Missing SET attempts.");

        var previous = write.Start;
        for (var i = 0; i < attempts.Length; i++)
        {
            var attempt = attempts[i];
            if (attempt.Number != i + 1 || attempt.Cache != cache || attempt.Key != write.Key ||
                attempt.Operation != write.Stamp.Operation || string.IsNullOrEmpty(attempt.Endpoint) ||
                attempt.Start < previous || attempt.End < attempt.Start || attempt.End > write.End ||
                attempt.Outcome is not ("ok" or "unsent" or "fail" or "info") ||
                (attempt.Outcome == "ok") != (write.Acked && i == attempts.Length - 1) ||
                (write.Stamp.Refused && attempt.Outcome == "info"))
                throw new InvalidDataException($"Invalid SET attempt {i + 1} for {write.Stamp.Operation}.");

            previous = attempt.End;
        }
    }
}

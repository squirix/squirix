using System;
using System.IO;

namespace Squirix.E2ETests.Fixtures;

internal readonly partial record struct RegisterAttempt
{
    internal static void Validate(string cache, in RegisterWrite write)
    {
        var attempts = write.Attempts;
        if (attempts.IsDefault || (write.Acked && attempts.IsEmpty))
            throw new InvalidDataException("Missing SET attempts.");

        var previous = write.Start;
        for (var i = 0; i < attempts.Length; i++)
        {
            var attempt = attempts[i];
            if (attempt.Number != i + 1 || !string.Equals(attempt.Cache, cache, StringComparison.Ordinal) || !string.Equals(attempt.Key, write.Key, StringComparison.Ordinal) ||
                !string.Equals(attempt.Operation, write.Stamp.Operation, StringComparison.Ordinal) || string.IsNullOrEmpty(attempt.Endpoint) ||
                attempt.Start < previous || attempt.End < attempt.Start || attempt.End > write.End ||
                attempt.Outcome is not ("ok" or "unsent" or "fail" or "info") ||
                string.Equals(attempt.Outcome, "ok", StringComparison.Ordinal) != (write.Acked && i == attempts.Length - 1) ||
                (write.Stamp.Refused && string.Equals(attempt.Outcome, "info", StringComparison.Ordinal)))
                throw new InvalidDataException($"Invalid SET attempt {i + 1} for {write.Stamp.Operation}.");

            previous = attempt.End;
        }
    }
}

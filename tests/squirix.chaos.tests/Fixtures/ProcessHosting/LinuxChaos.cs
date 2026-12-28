using System;
using TUnit.Core.Exceptions;

namespace Squirix.ChaosTests.Fixtures.ProcessHosting;

/// <summary>Distinguishes optional local prerequisites from a broken Linux chaos runner.</summary>
internal static class LinuxChaos
{
    internal static void Require(bool available, string reason)
    {
        if (available)
            return;

        if (string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_REQUIRE_LINUX_CHAOS"), "1", StringComparison.Ordinal))
            throw new InvalidOperationException(reason);

        throw new SkipTestException(reason);
    }
}

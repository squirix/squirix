namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Marks scenarios covered by nightly chaos runs and excluded from push and pull request suites.</summary>
internal static class ChaosSuite
{
    /// <summary>The trait name.</summary>
    internal const string TraitName = "Suite";

    /// <summary>The trait value.</summary>
    internal const string TraitValue = "Chaos";
}

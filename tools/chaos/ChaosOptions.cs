using System.Numerics;

namespace Squirix.Tools;

/// <summary>The configuration for a disposable process-chaos cluster.</summary>
/// <param name="Replicas">The number of server containers.</param>
/// <param name="Image">The image containing the server and E2E test host.</param>
/// <param name="Output">A fresh evidence directory.</param>
/// <param name="Commit">The commit recorded with the evidence.</param>
/// <param name="Seed">The reproducible fault seed.</param>
/// <param name="Scenario">The selected chaos scenario.</param>
/// <param name="FaultSeconds">The minimum duration of an active fault.</param>
internal sealed record ChaosOptions(int Replicas, string Image, string Output, string Commit, BigInteger Seed, string Scenario, int FaultSeconds);

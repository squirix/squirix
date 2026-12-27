namespace Squirix.Tools;

internal sealed record OptimizationPlan(
    string Parent, string Candidate, string InputHash, string Metric, int Seed, decimal UncertaintyPercent);

namespace Squirix.Tools;

internal sealed record OptimizationSample(
    string Run, string Revision, string InputHash, int WarmupSeconds, int Seconds, int Completed, decimal Value, bool Correct, bool GuardsPassed);

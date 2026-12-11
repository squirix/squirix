namespace Squirix.Benchmark;

internal sealed record Report(
    int SchemaVersion,
    string Protocol,
    bool Tls,
    string Workload,
    int Concurrency,
    double WarmupSeconds,
    double? DurationSeconds,
    int? RequestedOperations,
    double ElapsedSeconds,
    long Operations,
    double OpsPerSecond,
    double P50Ms,
    double P99Ms);

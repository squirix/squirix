using Squirix.Server.Attributes;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Limits concurrent large journal transfers and maximum payload recovery to two disk-intensive fixtures.</summary>
[Immutable]
public sealed class LargeJournalLimit : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => 2;
}

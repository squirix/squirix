using Squirix.Attributes;

namespace Squirix.E2ETests.Fixtures;

/// <summary>One SDK transport invocation for a captured SET. Discovery failures can precede every invocation.</summary>
/// <param name="Number">One-based invocation number.</param>
/// <param name="Cache">Cache name.</param>
/// <param name="Key">Register key.</param>
/// <param name="Operation">Operation identifier.</param>
/// <param name="Endpoint">Contacted endpoint.</param>
/// <param name="Group">Target group, if known.</param>
/// <param name="Term">Observed term.</param>
/// <param name="Epoch">Observed ownership epoch.</param>
/// <param name="Asking">Whether the request used ASKING.</param>
/// <param name="Start">Invocation start time.</param>
/// <param name="End">Invocation completion time.</param>
/// <param name="Outcome">Classified result.</param>
/// <param name="Error">Error code, if present.</param>
[Immutable]
internal readonly partial record struct RegisterAttempt(
    int Number,
    string Cache,
    string Key,
    string Operation,
    string Endpoint,
    string? Group,
    ulong? Term,
    ulong? Epoch,
    bool Asking,
    long Start,
    long End,
    string Outcome,
    string? Error);

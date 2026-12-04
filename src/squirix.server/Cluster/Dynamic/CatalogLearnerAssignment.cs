using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A nonvoting learner assignment at a committed catalog index.</summary>
/// <param name="Plan">The authorized candidate and replacement target.</param>
/// <param name="Revision">The committed catalog index authorizing the assignment.</param>
[Immutable]
internal sealed record CatalogLearnerAssignment(CatalogLearnerPlan Plan, ulong Revision);

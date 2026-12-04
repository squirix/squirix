using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The cluster identity and committed slot map stored at one catalog checkpoint.</summary>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Slots">Slot ranges at the checkpoint revision.</param>
[Immutable]
internal sealed record CatalogCheckpoint(Guid ClusterId, CatalogSlotMap Slots);

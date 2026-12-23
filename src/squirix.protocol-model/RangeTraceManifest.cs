using System;

namespace Squirix.ProtocolModel;

/// <summary>Expected identity and size are supplied by the independent schedule, never inferred from the last observed record.</summary>
/// <param name="Cluster">Expected cluster.</param>
/// <param name="Run">Schedule run.</param>
/// <param name="Revision">Model revision.</param>
/// <param name="Count">Expected event count.</param>
/// <param name="RequiredFault">Fault that must be observed, if specified.</param>
internal sealed record RangeTraceManifest(Guid Cluster, Guid Run, string Revision, int Count, string? RequiredFault);

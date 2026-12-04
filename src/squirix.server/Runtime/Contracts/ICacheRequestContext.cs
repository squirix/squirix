using Squirix.Server.Core;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Context required while routing and executing an inbound cache request.</summary>
internal interface ICacheRequestContext : IRoutedKeyContext
{
    bool Forwarded { get; }

    string? RequiredLocalGroup => null;

    ClusterDirectHint? ClusterDirectHint => null;

    bool ReportUnknownMutationOutcome { get; }

    string? AdmissionClientId { get; }

    object? LogScope => null;

    bool IsAdmitted(object gate);
}

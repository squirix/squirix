using Squirix.Networking.Scurry;
using Squirix.Server.Core;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Context required while routing and executing an inbound cache request.</summary>
internal interface ICacheRequestContext : IRoutedKeyContext
{
    string? AdmissionClientId { get; }

    ClusterDirectHint? ClusterDirectHint => null;

    bool Forwarded { get; }

    bool IsResp => false;

    object? LogScope => null;

    bool ReportUnknownMutationOutcome { get; }

    string? RequiredLocalGroup => null;

    void EnteredMutationQueue(CacheKey key)
    {
    }

    bool IsAdmitted(object gate);
}

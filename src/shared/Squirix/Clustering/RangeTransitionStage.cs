#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Last durable stage of an unreleased range change.</summary>
public enum RangeTransitionStage
{
    /// <summary>The source remains authoritative.</summary>
    AwaitingDecision = 0,

    /// <summary>The change is decided and awaits publication.</summary>
    Committed = 1,

    /// <summary>The change was rejected and awaits cleanup.</summary>
    Aborted = 2,

    /// <summary>Routes were published and cleanup is pending.</summary>
    Published = 3,
}

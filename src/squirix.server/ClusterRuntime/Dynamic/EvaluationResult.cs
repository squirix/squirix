namespace Squirix.Server.ClusterRuntime.Dynamic;

internal enum EvaluationResult
{
    /// <summary>The original attempt owns one pass.</summary>
    Pending = 0,

    /// <summary>The planner selected no action.</summary>
    NoAction = 1,

    /// <summary>The selected action entered the placement queue.</summary>
    Proposed = 2,

    /// <summary>Placement is paused.</summary>
    Paused = 3,

    /// <summary>Execution is disabled by policy.</summary>
    ObserveOnly = 4,

    /// <summary>Another placement transition is active.</summary>
    Busy = 5,

    /// <summary>Required evidence is unavailable.</summary>
    Missing = 6,

    /// <summary>No distinct sample is ready.</summary>
    Waiting = 7,

    /// <summary>The placement cooldown is active.</summary>
    Cooldown = 8,

    /// <summary>Admission refused the candidate or window.</summary>
    AdmissionVeto = 9,

    /// <summary>The pinned catalog changed before the decision.</summary>
    Superseded = 10,

    /// <summary>The original attempt lost authority or evidence.</summary>
    Unknown = 11,
}

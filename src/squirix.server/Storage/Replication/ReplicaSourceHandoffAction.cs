namespace Squirix.Server.Storage.Replication;

/// <summary>A source group's ordered changes to slot authority.</summary>
internal enum ReplicaSourceHandoffAction
{
    /// <summary>Fences operations in the exact interval and supplies an export barrier.</summary>
    Freeze = 1,

    /// <summary>Releases the matching fence when the catalog committed its abort.</summary>
    Abort = 2,

    /// <summary>Retains an old-epoch fence once the matching interval activated at the target.</summary>
    Retire = 3,
}

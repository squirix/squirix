namespace Squirix.Server.ClusterRuntime.Dynamic;

internal readonly record struct RangePlacementExecution(bool Leader, bool Replica, bool Transfer, bool Split, bool Merge)
{
    internal bool Allows(RangePlacementKind kind) => kind switch
    {
        RangePlacementKind.Leader => Leader,
        RangePlacementKind.Replica => Replica,
        RangePlacementKind.Transfer => Transfer,
        RangePlacementKind.SplitAndMove => Split && Transfer,
        RangePlacementKind.Merge => Merge,
        RangePlacementKind.Colocate => Merge && Transfer,
        _ => false,
    };
}

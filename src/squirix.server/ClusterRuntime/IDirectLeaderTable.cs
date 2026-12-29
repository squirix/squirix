namespace Squirix.Server.ClusterRuntime;

/// <summary>Local ownership without an election or a learned leader.</summary>
internal interface IDirectLeaderTable : IGroupLeaderTable
{
    string? SoleOwner { get; }
}

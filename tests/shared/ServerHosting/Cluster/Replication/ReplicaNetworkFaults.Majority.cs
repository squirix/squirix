using System;
using System.Collections.Generic;
using System.Threading;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal sealed partial class ReplicaNetworkFaults
{
    internal Link AllowOnly(string group, HashSet<string> voters)
    {
        var cut = new MajorityCut(group, voters);
        Volatile.Write(ref _majority, cut);
        return cut.Witness;
    }

    internal void HealMajority() => Volatile.Write(ref _majority, null);

    private sealed record MajorityCut(string Group, HashSet<string> Voters)
    {
        internal Link Witness { get; } = new(string.Empty, string.Empty);

        internal bool Allows(string group, string from, string to) =>
            !string.Equals(Group, group, StringComparison.Ordinal) || (Voters.Contains(from) && Voters.Contains(to));
    }
}

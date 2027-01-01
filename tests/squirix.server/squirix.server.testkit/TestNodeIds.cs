using System;

namespace Squirix.Server.TestKit;

internal static class TestNodeIds
{
    internal static string[] Without(string[] members, string nodeId)
    {
        var remaining = new string[members.Length - members.AsSpan().Count(nodeId)];
        var index = 0;
        foreach (var member in members)
        {
            if (!string.Equals(member, nodeId, StringComparison.Ordinal))
                remaining[index++] = member;
        }

        return remaining;
    }
}

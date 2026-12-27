using System;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Squirix.Tools;

/// <summary>Interprets the metrics and logs used as independent fault evidence.</summary>
internal static partial class ChaosEvidence
{
    [GeneratedRegex("""^(?<name>squirix_replication_(?:leader_authority|term))\{(?<labels>[^}]+)\}\s+(?<value>[0-9.eE+\-]+)$""", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex Gauge { get; }

    [GeneratedRegex("""(?:^|,)group="(?<group>[^"\\]*)"(?:,|$)""", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex Group { get; }

    [GeneratedRegex("""COMMIT_OUTCOME_UNKNOWN: operation '(?<operation>[0-9a-f]{32})'\.""", RegexOptions.CultureInvariant, 1000)]
    private static partial Regex Operation { get; }

    /// <summary>Reads authority and term observations from one node's Prometheus response.</summary>
    /// <param name="output">The HTTP metrics response.</param>
    /// <param name="group">The target group identifier.</param>
    /// <returns>The observed leadership term, or null without authority and a term.</returns>
    internal static long? ParseLeader(string output, string group)
    {
        double? authority = null;
        double? term = null;
        var text = output.AsSpan();
        foreach (var range in text.Split('\n'))
        {
            var match = Gauge.Match(text[range].TrimEnd('\r').ToString());
            if (!match.Success || !string.Equals(Group.Match(match.Groups["labels"].Value).Groups["group"].Value, group, StringComparison.Ordinal)
                || !double.TryParse(match.Groups["value"].Value, CultureInfo.InvariantCulture, out var number))
                continue;

            if (string.Equals(match.Groups["name"].Value, "squirix_replication_leader_authority", StringComparison.Ordinal))
                authority = number;
            else
                term = number;
        }

        var hasAuthority = Math.Abs(authority.GetValueOrDefault() - 1d) < double.Epsilon;
        return hasAuthority && term is { } epoch ? long.CreateChecked(epoch) : null;
    }

    /// <summary>Finds a refused operation tied to an ENOSPC append on the expected group journal.</summary>
    /// <param name="output">The bounded server log window.</param>
    /// <param name="group">The group whose append must have failed.</param>
    /// <returns>Evidence for one refused operation, or null if no matching failure is present.</returns>
    internal static JsonObject? FindDiskWriteFailure(string output, string group)
    {
        var path = $"{ChaosClusterSetup.Volume}/range-data/replication/grp-{Convert.ToHexString(Encoding.UTF8.GetBytes(group))}/group.log.";
        var text = output.AsSpan();
        foreach (var range in text.Split('\n'))
        {
            JsonDocument item;
            try
            {
                item = JsonDocument.Parse(output.AsMemory(range));
            }
            catch (JsonException)
            {
                continue;
            }

            using (item)
            {
                var entry = item.RootElement;
                if (entry.ValueKind != JsonValueKind.Object || !entry.TryGetProperty("EventId", out var eventId)
                    || eventId.ValueKind != JsonValueKind.Number || !eventId.TryGetInt32(out var id) || id != 4006
                    || !entry.TryGetProperty("Category", out var category) || category.ValueKind != JsonValueKind.String
                    || !category.ValueEquals("Squirix.Server.Node.Services.ReplicaGroupCommitter")
                    || !entry.TryGetProperty("Exception", out var error) || error.ValueKind != JsonValueKind.String)
                    continue;

                var cause = error.GetString()!;
                if (!cause.Contains("GroupLogAppendUnconfirmedException", StringComparison.Ordinal)
                    || !cause.Contains("System.IO.IOException: No space left on device", StringComparison.Ordinal)
                    || !cause.Contains(path, StringComparison.Ordinal))
                    continue;

                var operation = Operation.Match(cause);
                if (operation.Success)
                    return new JsonObject { ["group"] = group, ["operation_id"] = operation.Groups["operation"].Value, ["exception"] = cause };
            }
        }

        return null;
    }

    /// <summary>Creates the fault record written to the schedule and event stream.</summary>
    /// <param name="kind">The fault kind.</param>
    /// <param name="nodes">The selected node order.</param>
    /// <param name="leader">The observed leader before the fault, when applicable.</param>
    /// <returns>An independent JSON record.</returns>
    internal static JsonObject Step(string kind, int[] nodes, JsonObject? leader = null)
    {
        var order = new JsonArray();
        foreach (var node in nodes)
        {
            JsonNode? value = node;
            order.Add(value);
        }

        var step = new JsonObject { ["kind"] = kind, ["nodes"] = order };
        if (leader != null)
            step["leader_before"] = leader.DeepClone();

        return step;
    }
}

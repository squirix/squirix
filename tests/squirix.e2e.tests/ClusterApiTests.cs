using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Protects the API consumed by applications referencing both packages.</summary>
public sealed class ClusterApiTests
{
    private static readonly FrozenSet<string> Bootstrap = new[]
    {
        "Genesis", "GenesisOptions", "GenesisMember", "JoinOptions", "MetadataReplacementOptions",
    }.ToFrozenSet(StringComparer.Ordinal);

    /// <summary>Compares signatures, parameter defaults and exported models without loading either runtime.</summary>
    [Test]
    public async Task ManagementSurfacesMatch()
    {
        var client = Surface("Squirix");
        var server = Surface("Squirix.Server");
        _ = await Assert.That(client.Contains("T:Squirix.Clustering.Cluster")).IsTrue();
        _ = await Assert.That(string.Join('\n', client)).IsEqualTo(string.Join('\n', server));
    }

    private static SortedSet<string> Surface(string assembly)
    {
        const string prefix = "Squirix.Clustering.";
        var result = new SortedSet<string>(StringComparer.Ordinal);
        var path = Path.Join(AppContext.BaseDirectory, assembly + ".dll");
        foreach (var entry in ExportedApiMetadata.GetExportedApiIdentitySet(path, true))
        {
            var signature = entry.Replace("Squirix.Server.Clustering.", prefix, StringComparison.Ordinal);
            if (!signature.AsSpan(2).StartsWith(prefix, StringComparison.Ordinal))
                continue;

            var name = signature[(2 + prefix.Length)..].Split(':', 2)[0];
            if (!Bootstrap.Contains(name))
                _ = result.Add(signature);
        }

        return result;
    }
}

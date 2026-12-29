using System;
using System.Collections.Generic;
using System.IO;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Architecture;

/// <summary>
/// Non-NsDepCop architecture scans for replication composition hygiene.
/// Namespace DAG edges are enforced by <c language="csharp">config.nsdepcop</c>, not duplicated here.
/// </summary>
[Immutable]
public sealed class ReplicationDependencyArchitectureTests : ServerUnitTestBase
{
    /// <summary>Checks the replication namespace dependency boundaries using the configured patterns.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NsDepCopPolicyMatchesReplicationDag(CancellationToken cancellationToken)
    {
        var config = await File.ReadAllTextAsync(Path.Join(RepositoryPaths.FindRepositoryRoot(), "src", "squirix.server", "config.nsdepcop"), cancellationToken);
        var policy = new XmlDocument();
        policy.LoadXml(config);

        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime", "Squirix.Server.Storage.Journaling", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Transport", "Squirix.Server.Storage.Replication", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Storage.Journaling", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication.Child", "Squirix.Server.Storage.Replication.Child", false);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Storage.Replication", false);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Storage.Replication", "Squirix.Server.Node.Services", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Storage.Replication.Child", "Squirix.Server.Adapters.Wire", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Storage.Replication", "Squirix.Server.ClusterRuntime.Replication", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Adapters.Wire", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Node.Hosting", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Node.App", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.ClusterRuntime.Transport", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.ClusterRuntime.Replication", "Squirix.Server.Acorin", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Node.App", "Squirix.Server.Storage.Replication", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Node.App", "Squirix.Server.ClusterRuntime.Replication", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Node.App.Helpers", "Squirix.Server.ClusterRuntime.Replication.Child", true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Node.App.Decorators", "Squirix.Server.Storage.Replication.Child", true);
    }

    /// <summary>Replication sources must not declare writable static fields.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplicationHasNoWritableStaticFields(CancellationToken cancellationToken)
    {
        await using var stream = File.OpenRead(Path.Join(AppContext.BaseDirectory, "Squirix.Server.dll"));
        using var pe = new PEReader(stream);
        var metadata = pe.GetMetadataReader();
        var violations = new List<string>();
        foreach (var handle in metadata.TypeDefinitions)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var type = metadata.GetTypeDefinition(handle);
            var typeName = metadata.GetString(type.Name);
            if (typeName is ['<', ..])
                continue;

            var owner = type;
            while (owner.Namespace.IsNil && !owner.GetDeclaringType().IsNil)
                owner = metadata.GetTypeDefinition(owner.GetDeclaringType());

            var ns = metadata.GetString(owner.Namespace);
            if (!string.Equals(ns, "Squirix.Server.ClusterRuntime.Replication", StringComparison.Ordinal) &&
                !ns.StartsWith("Squirix.Server.ClusterRuntime.Replication.", StringComparison.Ordinal))
                continue;

            foreach (var fieldHandle in type.GetFields())
            {
                var field = metadata.GetFieldDefinition(fieldHandle);
                var fieldName = metadata.GetString(field.Name);
                if ((field.Attributes & (FieldAttributes.Static | FieldAttributes.InitOnly | FieldAttributes.Literal)) == FieldAttributes.Static)
                    violations.Add($"{ns}.{typeName}.{fieldName}");
            }
        }

        _ = await Assert.That(violations).IsEmpty().Because(string.Join(Environment.NewLine, violations));
    }
}

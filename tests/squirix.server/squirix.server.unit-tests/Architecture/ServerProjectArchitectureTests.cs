using System;
using System.Collections.Generic;
using System.IO;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Architecture;

/// <summary>Architecture rules for server project packaging, IVT, bootstrap, and dependency baselines.</summary>
[Immutable]
public sealed class ServerProjectArchitectureTests : ServerUnitTestBase
{
    /// <summary>Ensures standalone server bootstrap starts through the public native lifecycle.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BootstrapSourcesUsePackageHostStartup(CancellationToken cancellationToken)
    {
        var sources = await ServerArchitectureFixtures.ReadServerBootstrapSourceTextsAsync(cancellationToken);
        var combined = string.Join(Environment.NewLine, Array.ConvertAll(sources, static source => source.Text));

        _ = await Assert.That(combined).Contains("SquirixServer.StartAsync", StringComparison.Ordinal);
        _ = await Assert.That(combined).Contains("server.ApplicationStopping", StringComparison.Ordinal);
    }

    /// <summary>Ensures the standalone process host stays separate from the packable server runtime.</summary>
    [Test]
    public async Task HostProjectPacksAsGlobalToolExecutable()
    {
        var index = ServerArchitectureFixtures.ParseMsbuildProject(await ServerArchitectureFixtures.LoadProjectAsync("src/squirix.server.host/Squirix.Server.Host.csproj"));

        _ = await Assert.That(await index.RequirePropertyAsync("TargetFramework")).IsEqualTo("$(SquirixTargetFramework)");
        _ = await Assert.That(await index.RequirePropertyAsync("OutputType")).IsEqualTo("Exe");
        _ = await Assert.That(await index.RequirePropertyAsync("AssemblyName")).IsEqualTo("Squirix.Server.Host");
        _ = await Assert.That(await index.RequirePropertyAsync("RootNamespace")).IsEqualTo("Squirix.Server.Host");
        _ = await Assert.That(await index.RequirePropertyAsync("IsPackable")).IsEqualTo("true");
        _ = await Assert.That(await index.RequirePropertyAsync("PackAsTool")).IsEqualTo("true");
        _ = await Assert.That(await index.RequirePropertyAsync("ToolCommandName")).IsEqualTo("squirix-server");
        _ = await Assert.That(await index.RequirePropertyAsync("Version")).IsEqualTo("$(SquirixPackageVersion)");
        _ = await Assert.That(await index.RequirePropertyAsync("PackageVersion")).IsEqualTo("$(SquirixPackageVersion)");
        var projectReferences = await Assert.That<List<string>>(index.GetIncludes("ProjectReference")).IsNotNull();
        _ = await Assert.That(projectReferences[0]).IsEqualTo(@"..\squirix.server\Squirix.Server.csproj");
    }

    /// <summary>Ensures the server project keeps the approved ASP.NET Core hosting dependency baseline.</summary>
    [Test]
    public async Task HostingDependenciesMatchApprovedBaseline()
    {
        var index = ServerArchitectureFixtures.GetServerProjectIndex();
        _ = await Assert.That(index.GetIncludes("PackageReference")).DoesNotContain(static package => package.StartsWith("Grpc.", StringComparison.OrdinalIgnoreCase));
        _ = await Assert.That(index.GetIncludes("PackageReference"))
                        .DoesNotContain(static package => package.StartsWith("Microsoft.AspNetCore.", StringComparison.OrdinalIgnoreCase));
        var frameworks = index.GetIncludes("FrameworkReference") ?? [];
        _ = await Assert.That(frameworks).DoesNotContain("Microsoft.AspNetCore.App");
        string[] excluded =
        [
            "Microsoft.Extensions.Hosting",
            "Microsoft.Extensions.Hosting.Abstractions",
            "Microsoft.Extensions.DependencyInjection",
            "Microsoft.Extensions.DependencyInjection.Abstractions",
            "Microsoft.Extensions.Caching.Abstractions",
            "Microsoft.Extensions.Primitives",
        ];
        await using var stream = File.OpenRead(Path.Join(AppContext.BaseDirectory, "Squirix.Server.dll"));
        using var pe = new PEReader(stream);
        var metadata = pe.GetMetadataReader();
        foreach (var handle in metadata.AssemblyReferences)
            _ = await Assert.That(excluded).DoesNotContain(metadata.GetString(metadata.GetAssemblyReference(handle).Name));

        _ = await Assert.That(index.GetIncludes("PackageReference")).DoesNotContain("Microsoft.Extensions.Hosting");
    }

    /// <summary>Ensures InternalsVisibleTo grants match the approved server allowlist.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task InternalsVisibleToMatchesAllowlist(CancellationToken cancellationToken)
    {
        string[] approved =
        [
            "Squirix.ChaosTests",
            "Squirix.PerformanceTests",
            "Squirix.StressTests",
            "Squirix.Server.UnitTests",
            "Squirix.Server.IntegrationTests",
            "Squirix.Server.TestKit",
            "Squirix.Server.Benchmarks",
            "sqr-range-distribution",
            "DynamicProxyGenAssembly2",
        ];

        var root = RepositoryPaths.FindRepositoryRoot();
        var assemblyInfoPath = Path.Join(root, "src", "squirix.server", "Properties", "AssemblyInfo.cs");
        var text = await File.ReadAllTextAsync(assemblyInfoPath, cancellationToken);
        List<string> granted = [];
        var index = 0;
        while ((index = text.IndexOf("InternalsVisibleTo(\"", index, StringComparison.Ordinal)) >= 0)
        {
            index += "InternalsVisibleTo(\"".Length;
            var end = index + text.AsSpan(index).IndexOf('"');
            granted.Add(text[index..end]);
            index = end + 1;
        }

        granted.Sort(StringComparer.Ordinal);
        Array.Sort(approved, StringComparer.Ordinal);
        await SequenceAssert.EqualAsync(approved, granted, StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>Ensures the server runtime project has the required library package metadata.</summary>
    [Test]
    public async Task ServerProjectShouldBePackableLibrary()
    {
        var index = ServerArchitectureFixtures.GetServerProjectIndex();

        _ = await Assert.That(await index.RequirePropertyAsync("TargetFramework")).IsEqualTo("$(SquirixTargetFramework)");
        _ = await Assert.That(index.ContainsElement("OutputType")).IsFalse();
        _ = await Assert.That(await index.RequirePropertyAsync("AssemblyName")).IsEqualTo(ServerArchitectureNamespaces.Root);
        _ = await Assert.That(await index.RequirePropertyAsync("RootNamespace")).IsEqualTo(ServerArchitectureNamespaces.Root);
        _ = await Assert.That(await index.RequirePropertyAsync("PackageId")).IsEqualTo(ServerArchitectureNamespaces.PackageId);
        _ = await Assert.That(await index.RequirePropertyAsync("Version")).IsEqualTo("$(SquirixPackageVersion)");
        _ = await Assert.That(await index.RequirePropertyAsync("PackageVersion")).IsEqualTo("$(SquirixPackageVersion)");
        _ = await Assert.That(await index.RequirePropertyAsync("PackageLicenseExpression")).IsEqualTo("Apache-2.0");
        _ = await Assert.That(await index.RequirePropertyAsync("IsPackable")).IsEqualTo("true");
        _ = await Assert.That(await index.RequirePropertyAsync("TreatWarningsAsErrors")).IsEqualTo("true");
        _ = await Assert.That(await index.RequirePropertyAsync("Nullable")).IsEqualTo("enable");
    }

    /// <summary>Ensures product code does not use access-check bypass attributes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SourcesMustNotUseIgnoresAccessChecksTo(CancellationToken cancellationToken)
    {
        var root = Path.Join(RepositoryPaths.FindRepositoryRoot(), "src");
        var paths = new List<string>(ServerSourceFiles.EnumerateUnder(root));

        paths.Sort(StringComparer.Ordinal);
        foreach (var path in paths)
        {
            var text = await File.ReadAllTextAsync(path, cancellationToken);
            _ = await Assert.That(text.Contains("IgnoresAccessChecksTo", StringComparison.Ordinal)).IsFalse();
        }
    }
}

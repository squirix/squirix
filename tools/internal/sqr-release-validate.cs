#!/usr/bin/env dotnet
#:property PublishAot=false
#:property IsAotCompatible=true
#:property NoWarn=SA1649;S3903;IDE0010
#:property ImplicitUsings=disable
#:include shared/SqrTool.cs

// IDE0010 is suppressed: the nuspec metadata switch intentionally ignores unknown elements.

// The file-based release app keeps its options DTO inline so the validator remains directly runnable.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using static Squirix.Tools.SqrTool;

var packageProjects = new[]
{
    "src/squirix/Squirix.csproj",
    "src/squirix.extensions.caching/Squirix.Extensions.Caching.csproj",
    "src/squirix.server/Squirix.Server.csproj",
    "src/squirix.server.host/Squirix.Server.Host.csproj",
    "tools/squirix.benchmark/Squirix.Benchmark.csproj",
};

const string toolPackageId = "squirix.server.tool";
string[] releaseFrameworks = ["net10.0", "net11.0"];
var output = Console.Out;
var argv = Environment.GetCommandLineArgs()[1..];
if (argv.Length == 1 && (string.Equals(argv[0], "--help", StringComparison.OrdinalIgnoreCase) || string.Equals(argv[0], "-h", StringComparison.OrdinalIgnoreCase) ||
                         string.Equals(argv[0], "-?", StringComparison.OrdinalIgnoreCase)))
{
    await output.WriteLineAsync("sqr-release-validate — validate release readiness and package artifacts.", CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync("Usage:", CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(
                     "  dotnet run --file tools/internal/sqr-release-validate.cs -- [-SkipTests] [-SkipFormat] [-IncludeIntegrationTests] [-IncludeStressChecks] [-IncludeBenchmarks] [-Configuration Release] [-ArtifactsDirectory artifacts/release-validation] [-PackageVersion <ver>]", CancellationToken.None)
                .ConfigureAwait(false);
    return 0;
}

var options = await ParseOptionsAsync(argv).ConfigureAwait(false);
if (!options.IsValid)
    return 1;

var repoRoot = ResolveRepoRoot();
var dotnetPath = ResolveDotnetPath();
if (dotnetPath == null)
{
    await Console.Error.WriteLineAsync("ERROR: dotnet executable path is unavailable.", CancellationToken.None).ConfigureAwait(false);
    return 1;
}

var repoRootResolved = Path.GetFullPath(repoRoot);
var artifactsPath = Path.GetFullPath(Path.Join(repoRootResolved, options.ArtifactsDirectory));
var packageOutputPath = Path.Join(artifactsPath, "packages");
var smokePackageOutputPath = Path.Join(repoRootResolved, "artifacts", "packages");

try
{
    await StepAsync("Prepare artifacts directory").ConfigureAwait(false);
    if (!artifactsPath.StartsWith(repoRootResolved, StringComparison.OrdinalIgnoreCase) || string.Equals(artifactsPath, repoRootResolved, StringComparison.OrdinalIgnoreCase))
        throw new InvalidOperationException($"ArtifactsDirectory must resolve to a child directory inside the repository: {options.ArtifactsDirectory}");

    if (Directory.Exists(artifactsPath))
        Directory.Delete(artifactsPath, true);
    _ = Directory.CreateDirectory(packageOutputPath);

    await StepAsync("Validate package README").ConfigureAwait(false);
    var packageReadmePath = Path.Join(repoRootResolved, "README.md");
    if (!File.Exists(packageReadmePath))
        throw new FileNotFoundException($"Package README is missing: {packageReadmePath}");

    await StepAsync("Restore").ConfigureAwait(false);
    await RunDotnetOrThrowAsync(repoRootResolved, ["restore", "squirix.slnx"]).ConfigureAwait(false);

    if (!options.SkipFormat)
    {
        await StepAsync("Verify formatting").ConfigureAwait(false);
        await RunDotnetOrThrowAsync(repoRootResolved, ["format", "squirix.slnx", "--verify-no-changes", "--no-restore"]).ConfigureAwait(false);
    }

    await StepAsync("Build solution").ConfigureAwait(false);
    await RunDotnetOrThrowAsync(repoRootResolved, ["build", "squirix.slnx", "--configuration", options.Configuration, "--no-restore"]).ConfigureAwait(false);

    await StepAsync("Validate file-based tools").ConfigureAwait(false);
    await RunDotnetOrThrowAsync(repoRootResolved, ["run", "--file", "tools/internal/sqr-tools-verify.cs", "--"]).ConfigureAwait(false);

    await StepAsync("Validate file-based examples").ConfigureAwait(false);
    await RunDotnetOrThrowAsync(repoRootResolved, ["run", "--file", "tools/internal/sqr-examples-verify.cs", "--"]).ConfigureAwait(false);

    if (!options.SkipTests)
    {
        await StepAsync("Run unit tests").ConfigureAwait(false);
        await RunDotnetOrThrowAsync(
                repoRootResolved,
                ["test", "--project", "tests/squirix/squirix.unit-tests/Squirix.UnitTests.csproj", "--configuration", options.Configuration, "--no-build", "--verbosity", "normal"])
           .ConfigureAwait(false);
        await RunDotnetOrThrowAsync(
            repoRootResolved,
            [
                "test", "--project", "tests/squirix.server/squirix.server.unit-tests/Squirix.Server.UnitTests.csproj", "--configuration", options.Configuration, "--no-build", "--verbosity",
                "normal", "--treenode-filter", "/*/*/*/*[Suite!=Stress]",
            ]).ConfigureAwait(false);

        await StepAsync("Run smoke tests").ConfigureAwait(false);
        await RunDotnetOrThrowAsync(
            repoRootResolved,
            [
                "test", "--project", "tests/squirix.e2e.tests/Squirix.E2ETests.csproj", "--configuration", options.Configuration, "--no-build", "--verbosity",
                "normal", "--treenode-filter", "/*/*/*/*[Suite=Smoke]",
            ]).ConfigureAwait(false);

        if (options.IncludeIntegrationTests)
        {
            await StepAsync("Run integration tests").ConfigureAwait(false);
            await RunDotnetOrThrowAsync(
                repoRootResolved,
                [
                    "test", "--project", "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj", "--configuration", options.Configuration, "--no-build",
                    "--verbosity", "normal",
                ]).ConfigureAwait(false);
        }

        if (options.IncludeStressChecks)
        {
            await StepAsync("Run selected resiliency stress checks").ConfigureAwait(false);
            var code = await RunDotnetAsync(
                dotnetPath,
                repoRootResolved,
                [
                    "run",
                    "--file",
                    "tools/internal/sqr-resiliency-repeat.cs",
                    "--",
                    "-Iterations",
                    "2",
                    "-Configuration",
                    options.Configuration,
                    "-NoBuild",
                ],
                CancellationToken.None).ConfigureAwait(false);
            if (code != 0)
                throw new InvalidOperationException($"Selected resiliency stress checks failed with exit code {code.ToString(CultureInfo.InvariantCulture)}.");
        }
    }

    await StepAsync("Pack packages").ConfigureAwait(false);
    foreach (var project in packageProjects)
        await RunDotnetOrThrowAsync(repoRootResolved, NewPackArguments(project, options.Configuration, packageOutputPath, options.PackageVersion)).ConfigureAwait(false);

    await StepAsync("Validate package artifacts").ConfigureAwait(false);
    var packages = new List<string>(Directory.EnumerateFiles(packageOutputPath, "*.nupkg", SearchOption.TopDirectoryOnly));

    packages.Sort(StringComparer.OrdinalIgnoreCase);
    if (packages.Count != packageProjects.Length)
        throw new InvalidOperationException($"Expected {packageProjects.Length} .nupkg files in {packageOutputPath}.");

    string? toolVersion = null;
    foreach (var package in packages)
    {
        var packageName = Path.GetFileNameWithoutExtension(package);
        string? toolAssembly = null;
        if (packageName.StartsWith(toolPackageId + ".", StringComparison.OrdinalIgnoreCase))
        {
            toolAssembly = "Squirix.Server.Host";
            toolVersion = packageName[(toolPackageId.Length + 1)..];
        }
        else if (packageName.StartsWith("squirix.benchmark.", StringComparison.OrdinalIgnoreCase))
        {
            toolAssembly = "Squirix.Benchmark";
        }

        await ValidatePackageMetadataAsync(package, releaseFrameworks, toolAssembly, CancellationToken.None).ConfigureAwait(false);
    }

    if (toolVersion == null)
        throw new InvalidOperationException($"Package {toolPackageId} was not produced.");

    await StepAsync("Prepare external package smoke source").ConfigureAwait(false);
    if (Directory.Exists(smokePackageOutputPath))
        Directory.Delete(smokePackageOutputPath, true);
    _ = Directory.CreateDirectory(smokePackageOutputPath);
    foreach (var package in Directory.EnumerateFiles(packageOutputPath, "*.*nupkg", SearchOption.TopDirectoryOnly))
        File.Copy(package, Path.Join(smokePackageOutputPath, Path.GetFileName(package)));

    await StepAsync("Run external package smoke for both frameworks").ConfigureAwait(false);
    await RunDotnetOrThrowAsync(
        repoRootResolved, ["run", "--file", "tools/internal/sqr-package-smoke.cs", "--", "--use-existing-packages", options.Configuration, toolVersion]).ConfigureAwait(false);

    foreach (var framework in releaseFrameworks)
    {
        await StepAsync($"Install and run {toolPackageId} for {framework}").ConfigureAwait(false);
        var toolPath = Path.Join(artifactsPath, "tools", framework);
        await RunDotnetOrThrowAsync(
            repoRootResolved,
            ["tool", "install", toolPackageId, "--version", toolVersion, "--framework", framework, "--tool-path", toolPath, "--source", packageOutputPath]).ConfigureAwait(false);

        var toolCommand = Path.Join(toolPath, OperatingSystem.IsWindows() ? "squirix-server.exe" : "squirix-server");
        var toolExitCode = await RunDotnetAsync(toolCommand, repoRootResolved, ["version"], CancellationToken.None).ConfigureAwait(false);
        if (toolExitCode != 0)
            throw new InvalidOperationException($"The {framework} server tool failed with exit code {toolExitCode.ToString(CultureInfo.InvariantCulture)}.");
    }

    if (options.IncludeBenchmarks)
    {
        await StepAsync("Build benchmarks").ConfigureAwait(false);
        await RunDotnetOrThrowAsync(
            repoRootResolved,
            ["build", "benchmarks/squirix.benchmarks/Squirix.Benchmarks.csproj", "--configuration", options.Configuration, "--no-restore"]).ConfigureAwait(false);
    }

    await output.WriteLineAsync($"Release validation completed. Artifacts: {packageOutputPath}", CancellationToken.None).ConfigureAwait(false);
    return 0;
}
catch (InvalidOperationException ex)
{
    await Console.Error.WriteLineAsync(ex.Message, CancellationToken.None).ConfigureAwait(false);
    return 1;
}
catch (IOException ex)
{
    await Console.Error.WriteLineAsync(ex.Message, CancellationToken.None).ConfigureAwait(false);
    return 1;
}
catch (UnauthorizedAccessException ex)
{
    await Console.Error.WriteLineAsync(ex.Message, CancellationToken.None).ConfigureAwait(false);
    return 1;
}

static async Task<ReleaseOptions> ParseOptionsAsync(string[] args)
{
    var parsed = new ReleaseOptions();
    var argIndex = 0;
    while (argIndex < args.Length)
    {
        var a = args[argIndex];
        if (string.Equals(a, "-SkipTests", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--skip-tests", StringComparison.OrdinalIgnoreCase))
        {
            parsed.SkipTests = true;
            argIndex++;
            continue;
        }

        if (string.Equals(a, "-SkipFormat", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--skip-format", StringComparison.OrdinalIgnoreCase))
        {
            parsed.SkipFormat = true;
            argIndex++;
            continue;
        }

        if (string.Equals(a, "-IncludeIntegrationTests", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--include-integration-tests", StringComparison.OrdinalIgnoreCase))
        {
            parsed.IncludeIntegrationTests = true;
            argIndex++;
            continue;
        }

        if (string.Equals(a, "-IncludeStressChecks", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--include-stress-checks", StringComparison.OrdinalIgnoreCase))
        {
            parsed.IncludeStressChecks = true;
            argIndex++;
            continue;
        }

        if (string.Equals(a, "-IncludeBenchmarks", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--include-benchmarks", StringComparison.OrdinalIgnoreCase))
        {
            parsed.IncludeBenchmarks = true;
            argIndex++;
            continue;
        }

        if (string.Equals(a, "-Configuration", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--configuration", StringComparison.OrdinalIgnoreCase))
        {
            if (argIndex + 1 >= args.Length)
                return await ReleaseOptions.InvalidAsync("missing value for -Configuration").ConfigureAwait(false);

            parsed.Configuration = args[argIndex + 1];
            argIndex += 2;
            continue;
        }

        if (string.Equals(a, "-ArtifactsDirectory", StringComparison.OrdinalIgnoreCase) || string.Equals(a, "--artifacts-directory", StringComparison.OrdinalIgnoreCase))
        {
            if (argIndex + 1 >= args.Length)
                return await ReleaseOptions.InvalidAsync("missing value for -ArtifactsDirectory").ConfigureAwait(false);

            parsed.ArtifactsDirectory = args[argIndex + 1];
            argIndex += 2;
            continue;
        }

        if (!string.Equals(a, "-PackageVersion", StringComparison.OrdinalIgnoreCase) && !string.Equals(a, "--package-version", StringComparison.OrdinalIgnoreCase))
            return await ReleaseOptions.InvalidAsync($"unknown argument '{a}'").ConfigureAwait(false);
        if (argIndex + 1 >= args.Length)
            return await ReleaseOptions.InvalidAsync("missing value for -PackageVersion").ConfigureAwait(false);

        parsed.PackageVersion = args[argIndex + 1];
        argIndex += 2;
    }

    return parsed;
}

static Task StepAsync(string name)
{
    return Console.Out.WriteLineAsync($"==> {name}", CancellationToken.None);
}

async Task RunDotnetOrThrowAsync(string workingDirectory, IReadOnlyList<string> args)
{
    var code = await RunDotnetAsync(dotnetPath, workingDirectory, args, CancellationToken.None).ConfigureAwait(false);
    if (code != 0)
        throw new InvalidOperationException($"dotnet {string.Join(' ', args)} failed with exit code {code.ToString(CultureInfo.InvariantCulture)}.");
}

static IReadOnlyList<string> NewPackArguments(string projectPath, string configuration, string packageOutputPath, string packageVersion)
{
    var args = new List<string>
    {
        "pack",
        projectPath,
        "--configuration",
        configuration,
        "-o",
        packageOutputPath,
        "/p:ContinuousIntegrationBuild=true",
        "/p:SquirixPackAllFrameworks=true",
    };
    if (string.IsNullOrWhiteSpace(packageVersion))
        return args;
    args.Add($"/p:SquirixPackageVersion={packageVersion}");
    args.Add($"/p:PackageVersion={packageVersion}");
    return args;
}

static async Task ValidatePackageMetadataAsync(string packagePath, string[] frameworks, string? toolAssembly, CancellationToken cancellationToken)
{
    var archive = await ZipFile.OpenReadAsync(packagePath, cancellationToken).ConfigureAwait(false);
    await using (archive.ConfigureAwait(false))
    {
        var names = new List<string>();
        ZipArchiveEntry? nuspecEntry = null;
        foreach (var entry in archive.Entries)
        {
            names.Add(entry.FullName);
            if (nuspecEntry == null && entry.FullName.EndsWith(".nuspec", StringComparison.OrdinalIgnoreCase))
                nuspecEntry = entry;
        }

        var nameSpan = CollectionsMarshal.AsSpan(names);
        if (nuspecEntry == null)
            throw new InvalidOperationException($"Package has no nuspec: {packagePath}");

        var hasReadme = false;
        for (var i = 0; i < nameSpan.Length; i++)
        {
            if (!string.Equals(nameSpan[i], "README.md", StringComparison.Ordinal))
                continue;
            hasReadme = true;
            break;
        }

        if (!hasReadme)
            throw new InvalidOperationException($"Package has no README.md: {packagePath}");

        foreach (var framework in frameworks)
        {
            var prefix = toolAssembly != null ? $"tools/{framework}/any/" : $"lib/{framework}/";
            if (!HasAssembly(names, prefix))
                throw new InvalidOperationException($"Package has no assembly under {prefix}: {packagePath}");
            if (toolAssembly == null)
                continue;

            var runtimeConfig = archive.GetEntry(prefix + toolAssembly + ".runtimeconfig.json");
            if (runtimeConfig == null || archive.GetEntry(prefix + "DotnetToolSettings.xml") == null ||
                archive.GetEntry(prefix + toolAssembly + ".dll") == null)
                throw new InvalidOperationException($"Package has incomplete tool files under {prefix}: {packagePath}");

            var configStream = await runtimeConfig.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using (configStream.ConfigureAwait(false))
            {
                using var configReader = new StreamReader(configStream, leaveOpen: true);
                var json = await configReader.ReadToEndAsync(cancellationToken).ConfigureAwait(false);
                if (json.Contains("\"Microsoft.AspNetCore.App\"", StringComparison.Ordinal))
                    throw new InvalidOperationException($"The {toolAssembly} tool under {prefix} requires the ASP.NET Core shared framework: {packagePath}");
            }
        }

        var stream = await nuspecEntry.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using (stream.ConfigureAwait(false))
        {
            var settings = new XmlReaderSettings
            {
                Async = true,
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null,
            };
            using var reader = XmlReader.Create(stream, settings);
            await ValidateMetadataXmlAsync(reader, packagePath, cancellationToken).ConfigureAwait(false);
        }
    }
}

static bool HasAssembly(List<string> entries, string prefix)
{
    foreach (var entry in CollectionsMarshal.AsSpan(entries))
    {
        if (entry.StartsWith(prefix, StringComparison.Ordinal) && entry.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            return true;
    }

    return false;
}

static async Task ValidateMetadataXmlAsync(XmlReader reader, string packagePath, CancellationToken cancellationToken)
{
    var rootDepth = -1;
    while (await reader.ReadAsync().ConfigureAwait(false))
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (reader.NodeType != XmlNodeType.Element)
            continue;

        if (rootDepth < 0)
        {
            // The first element is the document root; <metadata> is expected as a direct child.
            rootDepth = reader.Depth;
            if (string.Equals(reader.LocalName, "metadata", StringComparison.Ordinal))
            {
                await ValidateMetadataElementAsync(reader, packagePath, cancellationToken).ConfigureAwait(false);
                return;
            }

            continue;
        }

        if (reader.Depth == rootDepth + 1 && string.Equals(reader.LocalName, "metadata", StringComparison.Ordinal))
        {
            await ValidateMetadataElementAsync(reader, packagePath, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!reader.IsEmptyElement)
            await reader.SkipAsync().ConfigureAwait(false);
    }

    throw new InvalidOperationException($"Package metadata is missing in {packagePath}.");
}

static async Task ValidateMetadataElementAsync(XmlReader reader, string packagePath, CancellationToken cancellationToken)
{
    string? id = null;
    string? version = null;
    string? authors = null;
    string? description = null;
    string? tags = null;
    string? repositoryUrl = null;
    string? license = null;

    var subtree = reader.ReadSubtree();
    try
    {
        while (await subtree.ReadAsync().ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (subtree.NodeType != XmlNodeType.Element || subtree.Depth != 1)
                continue;

            switch (subtree.LocalName)
            {
                case "id":
                    id = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
                case "version":
                    version = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
                case "authors":
                    authors = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
                case "description":
                    description = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
                case "tags":
                    tags = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
                case "repository":
                    repositoryUrl = subtree.GetAttribute("url")?.Trim();
                    break;
                case "license":
                    license = await ReadElementTextAsync(subtree).ConfigureAwait(false);
                    break;
            }
        }
    }
    finally
    {
        subtree.Dispose();
    }

    foreach (var (name, value) in new (string Name, string? Value)[] { ("id", id), ("version", version), ("authors", authors), ("description", description), ("tags", tags) })
    {
        if (string.IsNullOrWhiteSpace(value))
            throw new InvalidOperationException($"Package metadata '{name}' is missing in {packagePath}.");
    }

    if (string.IsNullOrWhiteSpace(repositoryUrl))
        throw new InvalidOperationException($"Package metadata 'repository.url' is missing in {packagePath}.");

    if (string.IsNullOrWhiteSpace(license))
        throw new InvalidOperationException($"Package metadata 'license' is missing in {packagePath}.");
}

static async Task<string> ReadElementTextAsync(XmlReader reader)
{
    if (reader.IsEmptyElement)
        return string.Empty;

    var subtree = reader.ReadSubtree();
    try
    {
        // Accumulating every descendant text node keeps the extracted value equivalent to XmlElement.InnerText
        // while fully consuming the subtree, so the caller's reader resumes at the next sibling.
        var text = new System.Text.StringBuilder();
        while (await subtree.ReadAsync().ConfigureAwait(false))
        {
            if (subtree.NodeType == XmlNodeType.Text || subtree.NodeType == XmlNodeType.CDATA)
                text.Append(subtree.Value);
        }

        return text.ToString().Trim();
    }
    finally
    {
        subtree.Dispose();
    }
}

internal sealed class ReleaseOptions
{
    internal string ArtifactsDirectory { get; set; } = "artifacts/release-validation";

    internal string Configuration { get; set; } = "Release";

    internal bool IncludeBenchmarks { get; set; }

    internal bool IncludeIntegrationTests { get; set; }

    internal bool IncludeStressChecks { get; set; }

    internal bool IsValid { get; private init; } = true;

    internal string PackageVersion { get; set; } = string.Empty;

    internal bool SkipFormat { get; set; }

    internal bool SkipTests { get; set; }

    internal static async Task<ReleaseOptions> InvalidAsync(string message)
    {
        await Console.Error.WriteLineAsync($"ERROR: {message}", CancellationToken.None).ConfigureAwait(false);
        return new ReleaseOptions { IsValid = false };
    }
}

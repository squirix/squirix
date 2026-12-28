#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ToolProcess.cs

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Squirix.Tools;

var checkLines = args is ["line-endings"];
if (!checkLines && args is not ["format"])
    throw new ArgumentException("Expected format or line-endings.", nameof(args));

string[] paths = [];
if (string.Equals(Environment.GetEnvironmentVariable("GITHUB_EVENT_NAME"), "pull_request", StringComparison.Ordinal))
{
    var branch = Environment.GetEnvironmentVariable("GITHUB_BASE_REF") ?? "develop";
    _ = await ToolProcess.RunAsync("git", ["fetch", "origin", branch, "--depth=1"]).ConfigureAwait(false);
    var diff = await ToolProcess.RunAsync("git", ["diff", "-z", "--name-only", "--diff-filter=ACMRT", $"origin/{branch}...HEAD"], true).ConfigureAwait(false);
    paths = diff.Split('\0', StringSplitOptions.RemoveEmptyEntries);
}

if (checkLines)
{
    var scripts = new HashSet<string>(".sh .bash .zsh .ps1 .psm1 .cmd .bat .py .pyw .csx".Split(' '), StringComparer.OrdinalIgnoreCase);
    var launchers = new HashSet<string>(StringComparer.Ordinal) { ".githooks/pre-commit", "tools/chaos/start.sh", "tools/ci/ndepend-console.sh" };
    var tracked = await ToolProcess.RunAsync("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], true).ConfigureAwait(false);
    foreach (var file in tracked.Split('\0', StringSplitOptions.RemoveEmptyEntries))
    {
        if (launchers.Contains(file) || !File.Exists(file))
            continue;

        if (scripts.Contains(Path.GetExtension(file)) || file.StartsWith(".githooks/", StringComparison.Ordinal))
            throw new InvalidDataException($"Use a C# file-based app for {file} (see contributing.md).");
    }

    var extensions = new HashSet<string>("cs csproj props targets sln slnx json md yml yaml editorconfig xml txt proto ps1 runsettings config toml http svg cshtml razor sql sh cmd bat mdc csx dockerfile gitignore gitattributes dockerignore license".Split(' '), StringComparer.OrdinalIgnoreCase);
    var failures = 0;
    foreach (var path in paths)
    {
        var name = Path.GetFileName(path);
        if (!extensions.Contains(name[(name.AsSpan().LastIndexOf('.') + 1)..]))
            continue;

        var blob = await ToolProcess.RunAsync("git", ["show", "HEAD:" + path], true).ConfigureAwait(false);
        if (blob.Contains('\r', StringComparison.Ordinal))
        {
            await Console.Error.WriteLineAsync($"CR found in {path}. Expected LF.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
            failures++;
        }
    }

    return failures == 0 ? 0 : 1;
}

var full = paths.Length == 0;
var globalPaths = new HashSet<string>(StringComparer.Ordinal) { ".editorconfig", "stylecop.json", "Directory.Build.props", "Directory.Packages.props", "global.json", "squirix.slnx" };
var roots = new HashSet<string>(StringComparer.Ordinal) { "src", "tests", "benchmarks", "samples" };
var includes = new List<string>();
foreach (var path in paths)
{
    if (globalPaths.Contains(path) ||
        path.EndsWith(".csproj", StringComparison.Ordinal) || path.EndsWith("/packages.lock.json", StringComparison.Ordinal))
        full = true;

    if (path.EndsWith(".cs", StringComparison.Ordinal) && roots.Contains(path.Split('/')[0]))
    {
        includes.Add("--include");
        includes.Add(path);
    }
}

if (full)
    _ = await ToolProcess.RunAsync("dotnet", ["format", "whitespace", "squirix.slnx", "--verify-no-changes", "--no-restore"]).ConfigureAwait(false);
else if (includes.Count > 0)
    _ = await ToolProcess.RunAsync("dotnet", ["format", "squirix.slnx", "--verify-no-changes", "--no-restore", .. includes]).ConfigureAwait(false);
return 0;

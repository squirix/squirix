#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ToolProcess.cs

using System;
using System.IO;
using Squirix.Tools;

var staged = await ToolProcess.RunAsync("git", ["diff", "--cached", "--name-only", "-z", "--diff-filter=ACM", "--", "*.md"], true).ConfigureAwait(false);
var files = staged.Split('\0', StringSplitOptions.RemoveEmptyEntries);
if (files.Length == 0)
    return;

string[] lint = ["--yes", "markdownlint-cli2", "--no-globs", "--config", ".markdownlint-cli2.jsonc"];
var runner = "npx";
if (OperatingSystem.IsWindows())
{
    runner = "node";
    lint = [FindNpx(), .. lint];
}

_ = await ToolProcess.RunAsync(runner, [.. lint, "--fix", .. files]).ConfigureAwait(false);
_ = await ToolProcess.RunAsync("git", ["add", "--", .. files]).ConfigureAwait(false);
_ = await ToolProcess.RunAsync(runner, [.. lint, .. files]).ConfigureAwait(false);

static string FindNpx()
{
    foreach (var folder in (Environment.GetEnvironmentVariable("PATH") ?? string.Empty).Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
    {
        var path = Path.Join(folder.Trim('"'), "node_modules", "npm", "bin", "npx-cli.js");
        if (File.Exists(path))
            return path;
    }

    throw new FileNotFoundException("Cannot locate npx-cli.js on PATH. Install Node.js with npm.");
}

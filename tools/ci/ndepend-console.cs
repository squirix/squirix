#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Text.RegularExpressions;
using System.Threading;
using Squirix.Tools;

var workspace = Environment.GetEnvironmentVariable("GITHUB_WORKSPACE");
while (await Console.In.ReadLineAsync(CancellationToken.None).ConfigureAwait(false) is { } line)
{
    if (!string.IsNullOrEmpty(workspace) && line.StartsWith("Warning ", StringComparison.Ordinal))
    {
        var match = Filter.MissingSource.Match(line);
        var path = match.Groups["path"].Value;
        if (match.Success && path.StartsWith(workspace + "/", StringComparison.Ordinal) && path.Contains("/obj/", StringComparison.Ordinal))
            continue;
    }

    Console.WriteLine(line);
}

namespace Squirix.Tools
{
    /// <summary>Recognizes missing intermediate sources in analyzer output.</summary>
    internal static partial class Filter
    {
        [GeneratedRegex(@"^Warning +The source (?:directory|file) \{(?<path>[^}]*)\} referenced by the PDB file of the assembly \{[^{}]+\} (?:can't be found|does not exist)\.\s*$", RegexOptions.ExplicitCapture, 1000)]
        internal static partial Regex MissingSource { get; }
    }
}

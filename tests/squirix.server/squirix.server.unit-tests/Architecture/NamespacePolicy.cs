using System;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using System.Xml;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Architecture;

internal static class NamespacePolicy
{
    internal static async Task AssertEdgeAsync(XmlDocument policy, string from, string to, bool expectedDisallowed)
    {
        var disallowed = false;
        foreach (XmlNode node in policy.GetElementsByTagName("Disallowed"))
        {
            if (node is not XmlElement edge || !NamespaceMatches(edge.GetAttribute("From"), from) || !NamespaceMatches(edge.GetAttribute("To"), to))
                continue;
            disallowed = true;
            break;
        }

        _ = await Assert.That(disallowed).IsEqualTo(expectedDisallowed).Because($"Dependency '{from}' to '{to}' has an unexpected policy.");
    }

    private static bool NamespaceMatches(string pattern, string name)
    {
        if (pattern is ['/', _, ..] && pattern[^1] == '/')
            return Regex.IsMatch(name, pattern[1..^1], RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
        if (string.Equals(pattern, "*", StringComparison.Ordinal))
            return true;
        if (!pattern.EndsWith(".*", StringComparison.Ordinal))
            return string.Equals(pattern, name, StringComparison.Ordinal);
        var prefix = pattern[..^2];
        return string.Equals(name, prefix, StringComparison.Ordinal) || name.StartsWith(prefix + ".", StringComparison.Ordinal);
    }
}

using System;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Copies the shared C# file layout into Rider settings layers.</summary>
internal static partial class RiderFileLayout
{
    private const string Key = "/Default/CodeStyle/CSharpFileLayoutPatterns/Pattern/@EntryValue";
    private const string SettingsFile = "GlobalSettingsStorage.DotSettings";
    private const string Close = "</wpf:ResourceDictionary>";
    private const string EmptyDictionary =
        "<wpf:ResourceDictionary xmlns:x=\"http://schemas.microsoft.com/winfx/2006/xaml\" "
        + "xmlns:s=\"clr-namespace:System;assembly=mscorlib\" "
        + "xmlns:wpf=\"http://schemas.microsoft.com/winfx/2006/xaml/presentation\" "
        + "xml:space=\"preserve\">\n" + Close + "\n";

    [GeneratedRegex("^Rider(?<version>[0-9]+(?:\\.[0-9]+)*)$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant, 1000)]
    private static partial Regex RiderVersion { get; }

    [GeneratedRegex("<s:String x:Key=\"" + Key + "\">.*?</s:String>", RegexOptions.Singleline | RegexOptions.CultureInvariant, 1000)]
    private static partial Regex Entry { get; }

    /// <summary>Encodes a Rider pattern as a settings entry.</summary>
    /// <param name="xml">The Rider pattern XML.</param>
    /// <returns>The settings entry.</returns>
    internal static string EncodePattern(string xml)
    {
        var text = new StringBuilder();
        _ = text.Append($"<s:String x:Key=\"{Key}\">");
        foreach (var character in xml.AsSpan().Trim())
        {
            _ = character switch
            {
                '&' => text.Append("&amp;"),
                '<' => text.Append("&lt;"),
                '>' => text.Append("&gt;"),
                _ => text.Append(character),
            };
        }

        return text.Append("\n</s:String>").ToString();
    }

    /// <summary>Finds the newest versioned global settings file under JetBrains roaming settings.</summary>
    /// <param name="appData">The roaming application data directory.</param>
    /// <returns>The global settings path when present.</returns>
    internal static string? FindGlobal(string? appData)
    {
        var root = JetBrainsRoot(appData);
        if (root == null || !Directory.Exists(root))
            return null;

        string? newest = null;
        string? version = null;
        foreach (var folder in Directory.EnumerateDirectories(root, "Rider*"))
        {
            var path = ResolveLinks(Path.Join(folder, "resharper-host", SettingsFile));
            if (!File.Exists(path) || !IsGlobal(root, path, out var candidate))
                continue;

            var order = version == null ? 1 : CompareVersions(candidate, version);
            if (order > 0 || (order == 0 && string.Compare(path, newest, StringComparison.OrdinalIgnoreCase) > 0))
            {
                newest = path;
                version = candidate;
            }
        }

        return newest;
    }

    /// <summary>Updates the selected settings layer and preserves its UTF-8 byte-order mark.</summary>
    /// <param name="path">The settings file to update.</param>
    /// <param name="solution">The approved solution settings file.</param>
    /// <param name="appData">The roaming application data directory.</param>
    /// <param name="entry">The serialized layout entry.</param>
    /// <returns>A task that completes once the settings are written.</returns>
    internal static async Task UpsertAsync(string path, string solution, string? appData, string entry)
    {
        var target = ResolveLinks(path);
        var root = JetBrainsRoot(appData);
        RequireAllowed(target, ResolveLinks(solution), root);
        var bytes = File.Exists(target) ? await File.ReadAllBytesAsync(target, CancellationToken.None).ConfigureAwait(false) : [];
        var preamble = Encoding.UTF8.GetPreamble();
        var bom = bytes.AsSpan().StartsWith(preamble);
        var text = Encoding.UTF8.GetString(bytes.AsSpan(bom ? preamble.Length : 0));
        if (text.Length == 0)
            text = EmptyDictionary;

        text = text.ReplaceLineEndings("\n");
        var match = Entry.Match(text);
        text = match.Success
            ? string.Concat(text.AsSpan(0, match.Index), entry, text.AsSpan(match.Index + match.Length))
            : text.Replace(Close, $"\t{entry}\n{Close}", StringComparison.Ordinal);
        var body = Encoding.UTF8.GetBytes(text);
        await File.WriteAllBytesAsync(target, bom ? [.. preamble, .. body] : body, CancellationToken.None).ConfigureAwait(false);
    }

    private static string? JetBrainsRoot(string? appData) =>
        string.IsNullOrEmpty(appData) ? null : ResolveLinks(Path.Join(appData, "JetBrains"));

    private static void RequireAllowed(string path, string solution, string? root)
    {
        var comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        if (!string.Equals(path, solution, comparison) && (root == null || !IsGlobal(root, path, out _)))
            throw new ArgumentException($"Refusing to write unexpected DotSettings path: {path}", nameof(path));
    }

    private static bool IsGlobal(string root, string path, out string version)
    {
        version = string.Empty;
        var relative = Path.GetRelativePath(root, path);
        var folder = Path.GetDirectoryName(relative);
        if (folder == null || Path.IsPathRooted(relative)
            || !string.Equals(Path.GetFileName(relative), SettingsFile, StringComparison.OrdinalIgnoreCase)
            || !string.Equals(Path.GetFileName(folder), "resharper-host", StringComparison.OrdinalIgnoreCase))
            return false;

        var product = Path.GetDirectoryName(folder);
        var match = RiderVersion.Match(product ?? string.Empty);
        if (!match.Success)
            return false;

        version = match.Groups["version"].Value;
        return true;
    }

    private static int CompareVersions(string left, string right)
    {
        var first = left.AsSpan().Split('.');
        var second = right.AsSpan().Split('.');
        while (first.MoveNext())
        {
            if (!second.MoveNext())
                return 1;

            var a = BigInteger.Parse(left.AsSpan()[first.Current], CultureInfo.InvariantCulture);
            var b = BigInteger.Parse(right.AsSpan()[second.Current], CultureInfo.InvariantCulture);
            var order = a.CompareTo(b);
            if (order != 0)
                return order;
        }

        return second.MoveNext() ? -1 : 0;
    }

    private static string ResolveLinks(string path)
    {
        var fullPath = Path.GetFullPath(path);
        var root = Path.GetPathRoot(fullPath)!;
        var current = root;
        var relative = fullPath.AsSpan(root.Length);
        foreach (var part in relative.Split(Path.DirectorySeparatorChar))
        {
            if (relative[part].IsEmpty)
                continue;

            current = Path.Join(current, relative[part].ToString());
            FileSystemInfo info = Directory.Exists(current) ? new DirectoryInfo(current) : new FileInfo(current);
            if (info.LinkTarget != null)
                current = info.ResolveLinkTarget(true)?.FullName ?? current;
        }

        return current;
    }
}

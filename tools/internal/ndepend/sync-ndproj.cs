#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.IO;
using System.Threading;
using System.Xml;

var toolDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string;
var sourceRepo = toolDirectory == null ? Environment.CurrentDirectory : Path.GetFullPath(Path.Join(toolDirectory, "..", "..", ".."));
var repo = sourceRepo;
if (args.Length == 2 && string.Equals(args[0], "--repo", StringComparison.Ordinal))
{
    repo = Path.GetFullPath(args[1]);
}
else if (args.Length != 0)
{
    await Console.Error.WriteLineAsync("Expected an optional --repo directory.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

var projectPath = Path.Join(repo, "squirix.ndproj");
var rulesPath = Path.Join(sourceRepo, "build", "ndepend", "squirix.ndrules");
var project = new XmlDocument { PreserveWhitespace = true };
project.LoadXml(await File.ReadAllTextAsync(projectPath, CancellationToken.None).ConfigureAwait(false));
var rules = new XmlDocument { PreserveWhitespace = true };
rules.LoadXml(await File.ReadAllTextAsync(rulesPath, CancellationToken.None).ConfigureAwait(false));
var root = project.DocumentElement!;
var runtime = RequireElement(root, "RuntimeProfileDesc");
var queries = RequireElement(root, "Queries");
Remove(root["IDEFiles"]);
var ide = project.CreateElement("IDEFiles");
ide.InnerXml = """<IDEFile FilePath=".\squirix.slnx" Filters="" Configuration="DEBUG|AnyCPU"><RootDirResolvingInfo Enabled="False" Hints="Debug|bin|.bin|b|AnyCPU|x64|x86|v*.*|net*" TimeOut="10"><RootDir>.</RootDir></RootDirResolvingInfo></IDEFile>""";
_ = root.InsertBefore(ide, runtime);

var ruleQueries = RequireElement(rules.DocumentElement!, "Queries");
Remove(queries.SelectSingleNode("./Group[@Name='squirix JustMyCode']"));
var just = RequireNode(queries.SelectSingleNode("./Group[@Name='Defining JustMyCode']"), "JustMyCode group");

var customQueries = RequireElement(ruleQueries, "CustomJustMyCodeQueries");
foreach (XmlNode query in just.SelectNodes("./Query")!)
{
    if (query.InnerText.Contains("// <Name>", StringComparison.Ordinal))
        Remove(query);
}

foreach (XmlNode query in customQueries.SelectNodes("./Query")!)
    _ = just.AppendChild(project.ImportNode(query, true));

foreach (XmlElement rule in ruleQueries.SelectNodes("./CustomRuleOverrides/Query")!)
{
    var token = rule.GetAttribute("RuleToken");
    var groupName = rule.GetAttribute("Group");
    if (string.IsNullOrEmpty(token) || string.IsNullOrEmpty(groupName))
        throw new InvalidDataException("CustomRuleOverrides Query must specify RuleToken and Group attributes.");

    if (!rule.InnerText.Contains($"// <Id>{token}:", StringComparison.Ordinal))
        throw new InvalidDataException($"Rule override '{token}' must include its explicit stock-rule Id.");

    var group = RequireNode(FindGroup(root.GetElementsByTagName("Group"), groupName), $"group '{groupName}'");

    string? displayName = null;
    var ruleText = rule.InnerText.AsSpan();
    foreach (var range in ruleText.Split('\n'))
    {
        var line = ruleText[range];
        if (line.StartsWith("// <Name>", StringComparison.Ordinal) && line.EndsWith("</Name>", StringComparison.Ordinal))
        {
            displayName = line.ToString();
            break;
        }
    }

    XmlNode? target = null;
    foreach (XmlNode query in group.SelectNodes(".//Query")!)
    {
        var value = query.InnerText;
        if (!value.Contains($"${token}$", StringComparison.Ordinal)
            && !value.Contains($"// <Id>{token}:", StringComparison.Ordinal)
            && !value.Contains($"// {token} squirix override", StringComparison.Ordinal)
            && (displayName == null || !value.Contains(displayName, StringComparison.Ordinal)))
            continue;

        if (target == null)
            target = query;
        else
            Remove(query);
    }

    target = RequireNode(target, $"target of rule override '{token}'");
    var replacement = project.ImportNode(rule, true);
    _ = replacement.Attributes!.RemoveNamedItem("RuleToken");
    _ = replacement.Attributes.RemoveNamedItem("Group");
    _ = target.ParentNode!.ReplaceChild(replacement, target);
}

Remove(root["RuleFiles"]);
string[] inactive = ["ND1500", "ND1501", "ND1502", "ND1503", "ND1504", "ND1505", "ND2201"];
foreach (XmlElement query in root.GetElementsByTagName("Query"))
{
    var queryText = query.InnerText;
    foreach (var token in inactive)
    {
        if (queryText.Contains($"${token}$", StringComparison.Ordinal) || queryText.Contains($"// <Id>{token}:", StringComparison.Ordinal))
        {
            query.SetAttribute("Active", "False");
            break;
        }
    }
}

// NDepend's checked-in XML uses compact empty tags and an LF-only declaration on the root line.
var xml = root.OuterXml.Replace(" />", "/>", StringComparison.Ordinal);
var lines = xml.ReplaceLineEndings("\n").TrimEnd('\n').Split('\n');
for (var i = 0; i < lines.Length; i++)
    lines[i] = lines[i].TrimEnd();

await File.WriteAllTextAsync(projectPath, "<?xml version=\"1.0\" encoding=\"utf-8\"?>" + string.Join('\n', lines) + "\n", CancellationToken.None).ConfigureAwait(false);
await Console.Out.WriteLineAsync($"Updated {projectPath}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
return 0;

static XmlNode RequireElement(XmlNode parent, string name)
{
    return RequireNode(parent[name], name);
}

static XmlNode RequireNode(XmlNode? node, string description)
{
    return node ?? MissingNode(description);
}

static XmlNode MissingNode(string description)
{
    throw new InvalidDataException($"Unexpected NDepend XML: {description} was not found.");
}

static void Remove(XmlNode? node)
{
    _ = node?.ParentNode?.RemoveChild(node);
}

static XmlElement? FindGroup(XmlNodeList groups, string name)
{
    foreach (XmlElement group in groups)
    {
        if (string.Equals(group.GetAttribute("Name"), name, StringComparison.Ordinal))
            return group;
    }

    return null;
}

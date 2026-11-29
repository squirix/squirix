#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include shared/RiderFileLayout.cs

using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

var scratch = Directory.CreateTempSubdirectory("squirix-rider-layout-");
try
{
    _ = await CreateSettingsAsync(scratch.FullName, "Rider2026.2").ConfigureAwait(false);
    var newest = await CreateSettingsAsync(scratch.FullName, "Rider2026.10").ConfigureAwait(false);
    _ = await CreateSettingsAsync(scratch.FullName, "Rider2027.EAP").ConfigureAwait(false);
    Check(
        string.Equals(newest, RiderFileLayout.FindGlobal(scratch.FullName), StringComparison.Ordinal),
        "The highest numeric Rider version must win over a lower version and an unversioned directory.");

    var solution = Path.Join(scratch.FullName, "squirix.slnx.DotSettings");
    var entry = RiderFileLayout.EncodePattern("<Layout x=\"a & b\"/>");
    var bom = Encoding.UTF8.GetPreamble();
    await File.WriteAllBytesAsync(newest, bom, CancellationToken.None).ConfigureAwait(false);
    await RiderFileLayout.UpsertAsync(newest, solution, scratch.FullName, entry).ConfigureAwait(false);
    var original = await File.ReadAllBytesAsync(newest, CancellationToken.None).ConfigureAwait(false);
    Check(original.AsSpan().StartsWith(bom), "Updating a Rider settings file must retain its UTF-8 BOM.");
    var text = Encoding.UTF8.GetString(original.AsSpan(bom.Length));
    Check(text.Contains("&lt;Layout x=\"a &amp; b\"/&gt;", StringComparison.Ordinal), "The layout must be escaped inside the settings entry.");

    var replacement = RiderFileLayout.EncodePattern("<Replacement/>");
    await RiderFileLayout.UpsertAsync(newest, solution, scratch.FullName, replacement).ConfigureAwait(false);
    text = await File.ReadAllTextAsync(newest, CancellationToken.None).ConfigureAwait(false);
    Check(text.Contains(replacement, StringComparison.Ordinal) && !text.Contains(entry, StringComparison.Ordinal), "Resync must replace the old key.");

    var unrelated = await CreateSettingsAsync(scratch.FullName, "OtherProduct").ConfigureAwait(false);
    var protectedFile = false;
    try
    {
        await RiderFileLayout.UpsertAsync(unrelated, solution, scratch.FullName, entry).ConfigureAwait(false);
    }
    catch (ArgumentException error) when (string.Equals(error.ParamName, "path", StringComparison.Ordinal))
    {
        protectedFile = true;
    }

    Check(protectedFile && new FileInfo(unrelated).Length == 0, "An unrelated JetBrains settings file must stay untouched.");
    await Console.Out.WriteLineAsync("Rider file layout controls passed.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
}
finally
{
    scratch.Delete(true);
}

static async Task<string> CreateSettingsAsync(string appData, string product)
{
    var directory = Directory.CreateDirectory(Path.Join(appData, "JetBrains", product, "resharper-host"));
    var path = Path.Join(directory.FullName, "GlobalSettingsStorage.DotSettings");
    await File.WriteAllTextAsync(path, string.Empty, CancellationToken.None).ConfigureAwait(false);
    return path;
}

static void Check(bool result, string message)
{
    if (!result)
        throw new InvalidOperationException(message);
}

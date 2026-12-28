#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.IO;
using System.Runtime.CompilerServices;

Clean(new DirectoryInfo(FindRoot()));

static string FindRoot([CallerFilePath] string file = "")
{
    var root = Path.GetFullPath(Path.Join(Path.GetDirectoryName(file), "..", ".."));
    return File.Exists(Path.Join(root, "squirix.slnx")) ? root : throw new DirectoryNotFoundException("Cannot locate the repository.");
}

static void Clean(DirectoryInfo folder)
{
    foreach (var child in folder.EnumerateDirectories())
    {
        if (child.Attributes.HasFlag(FileAttributes.ReparsePoint) || string.Equals(child.Name, ".git", StringComparison.OrdinalIgnoreCase))
            continue;

        if (string.Equals(child.Name, "bin", StringComparison.OrdinalIgnoreCase) || string.Equals(child.Name, "obj", StringComparison.OrdinalIgnoreCase))
        {
            child.Delete(true);
            Console.WriteLine($"Removed {child.FullName}");
        }
        else
        {
            Clean(child);
        }
    }
}

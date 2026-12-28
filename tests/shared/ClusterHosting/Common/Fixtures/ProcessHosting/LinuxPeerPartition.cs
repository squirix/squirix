using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Partitions specified raft ports on loopback in the Linux chaos container.</summary>
internal sealed class LinuxPeerPartition : IAsyncDisposable
{
    private const string TestUser = "61800";
    private readonly string[] _rule;

    private LinuxPeerPartition(string[] rule)
    {
        _rule = rule;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await ApplyAsync("/usr/sbin/ip6tables", "-D", _rule, CancellationToken.None);
        }
        finally
        {
            await ApplyAsync("/usr/sbin/iptables", "-D", _rule, CancellationToken.None);
        }
    }

    internal static async Task<LinuxPeerPartition> IsolateAsync(string peerPorts, bool oneUser, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        string[] owners = oneUser ? ["-m", "owner", "--uid-owner", TestUser] : [];
        string[] rule = ["-o", "lo", "-p", "tcp", .. owners, "-m", "multiport", "--ports", peerPorts, "-j", "REJECT", "--reject-with", "tcp-reset"];
        await ApplyAsync("/usr/sbin/iptables", "-A", rule, CancellationToken.None);
        try
        {
            await ApplyAsync("/usr/sbin/ip6tables", "-A", rule, CancellationToken.None);
        }
        catch
        {
            await ApplyAsync("/usr/sbin/iptables", "-D", rule, CancellationToken.None);
            throw;
        }

        return new LinuxPeerPartition(rule);
    }

    internal static async Task UseTestUserAsync(ProcessStartInfo start, string directory, string nodeId, CancellationToken token)
    {
        if (!OperatingSystem.IsLinux() || !File.Exists("/.dockerenv"))
            throw new InvalidOperationException("A separate process user requires the Linux chaos container.");

        var volume = Directory.CreateDirectory(Path.Join(directory, nodeId)).FullName;
        File.SetUnixFileMode(directory, File.GetUnixFileMode(directory) | UnixFileMode.OtherExecute);
        await RunAsync("/usr/bin/chown", ["--", TestUser + ":" + TestUser, volume, start.WorkingDirectory], token);
        if (start.Environment.TryGetValue("SQUIRIX_TLS_CERTIFICATE_PATH", out var certificate) && certificate != null)
        {
            var shared = Path.Join(start.WorkingDirectory, "localhost-test.pfx");
            File.Copy(certificate, shared);
            File.SetUnixFileMode(shared, UnixFileMode.UserRead | UnixFileMode.OtherRead);
            start.Environment["SQUIRIX_TLS_CERTIFICATE_PATH"] = shared;
        }

        var program = start.FileName;
        var arguments = new string[start.ArgumentList.Count];
        start.ArgumentList.CopyTo(arguments, 0);
        start.FileName = "/usr/bin/setpriv";
        start.ArgumentList.Clear();
        start.ArgumentList.Add("--reuid=" + TestUser);
        start.ArgumentList.Add("--regid=" + TestUser);
        start.ArgumentList.Add("--clear-groups");
        start.ArgumentList.Add("--no-new-privs");
        start.ArgumentList.Add(program);
        foreach (var argument in arguments)
            start.ArgumentList.Add(argument);
    }

    private static Task ApplyAsync(string tool, string operation, string[] rule, CancellationToken token) => RunAsync(tool, ["-w", "5", operation, "OUTPUT", .. rule], token);

    private static async Task RunAsync(string executable, string[] arguments, CancellationToken token)
    {
        var start = new ProcessStartInfo(executable) { UseShellExecute = false, RedirectStandardError = true };
        foreach (var argument in arguments)
            start.ArgumentList.Add(argument);

        using var process = Process.Start(start) ?? ThrowStartFailed(executable);

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(10));
        var diagnostics = await process.StandardError.ReadToEndAsync(deadline.Token);
        await process.WaitForExitAsync(deadline.Token);
        if (process.ExitCode != 0)
            throw new InvalidOperationException($"{executable} exited with code {process.ExitCode}. {diagnostics}");
    }

    private static Process ThrowStartFailed(string executable) => throw new InvalidOperationException($"Could not launch {executable}.");
}

#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ToolProcess.cs

using System;
using System.IO;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

var github = Environment.GetEnvironmentVariable("GITHUB_ENV");
if (OperatingSystem.IsMacOS() && !string.IsNullOrEmpty(github))
{
    var directory = Directory.CreateTempSubdirectory("squirix-https-");
    var path = Path.Join(directory.FullName, "localhost.pfx");
    var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(24));
    Console.WriteLine($"::add-mask::{password}");
    using var key = RSA.Create(2048);
    var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
    request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
    request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
    request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1")], false));
    var names = new SubjectAlternativeNameBuilder();
    names.AddDnsName("localhost");
    names.AddIpAddress(IPAddress.Loopback);
    names.AddIpAddress(IPAddress.IPv6Loopback);
    request.CertificateExtensions.Add(names.Build());
    var now = DateTimeOffset.UtcNow;
    using var certificate = request.CreateSelfSigned(now, now.AddDays(2));
    await File.WriteAllBytesAsync(path, certificate.Export(X509ContentType.Pfx, password), CancellationToken.None).ConfigureAwait(false);
    File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite);
    await ExportAsync($"SQUIRIX_TLS_CERTIFICATE_PATH={path}\nSQUIRIX_TLS_CERTIFICATE_PASSWORD={password}").ConfigureAwait(false);
}
else
{
    _ = await ToolProcess.RunAsync("dotnet", ["dev-certs", "https"]).ConfigureAwait(false);
}

if (!OperatingSystem.IsLinux())
{
    await ExportAsync("SQUIRIX_ALLOW_UNTRUSTED_DEV_HTTPS=1").ConfigureAwait(false);
    return;
}

try
{
    _ = await ToolProcess.RunAsync("dotnet", ["dev-certs", "https", "--trust"]).ConfigureAwait(false);
}
catch (InvalidOperationException failure)
{
    await Console.Error.WriteLineAsync(failure.Message.AsMemory(), CancellationToken.None).ConfigureAwait(false);
}

var trust = Path.Join(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".aspnet/dev-certs/trust");
var system = Environment.GetEnvironmentVariable("SSL_CERT_DIR");
if (string.IsNullOrEmpty(system))
{
    string[] candidates = ["/etc/ssl/certs", "/etc/pki/tls/certs", "/usr/lib/ssl/certs"];
    system = Array.Find(candidates, Directory.Exists);
}

var directories = string.IsNullOrEmpty(system) ? trust : trust + ":" + system;
Environment.SetEnvironmentVariable("SSL_CERT_DIR", directories);
await ExportAsync($"SSL_CERT_DIR={directories}").ConfigureAwait(false);
_ = await ToolProcess.RunAsync("dotnet", ["dev-certs", "https", "--check", "--trust"]).ConfigureAwait(false);

async Task ExportAsync(string setting)
{
    if (!string.IsNullOrEmpty(github))
        await File.AppendAllTextAsync(github, setting + "\n", CancellationToken.None).ConfigureAwait(false);
}

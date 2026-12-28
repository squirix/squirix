#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.IO;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;

const string Folder = "/mtls";
_ = Directory.CreateDirectory(Folder);
var now = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
var expiry = now.AddDays(825);
using var caKey = RSA.Create(4096);
var ca = Request("Squirix Docker Cluster CA", caKey);
ca.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
using var root = ca.CreateSelfSigned(now, expiry);
await SaveAsync("cluster-ca", caKey, root).ConfigureAwait(false);
using var publicRoot = X509CertificateLoader.LoadCertificate(root.RawData);
foreach (var node in "ABCD")
{
    using var key = RSA.Create(2048);
    var request = Request(node.ToString(), key);
    using var issued = request.Create(root, now, expiry, RandomNumberGenerator.GetBytes(16));
    using var certificate = issued.CopyWithPrivateKey(key);
    await SaveAsync($"node-{node}", key, certificate).ConfigureAwait(false);
    var chain = new X509Certificate2Collection { publicRoot, certificate };
    await File.WriteAllBytesAsync($"{Folder}/node-{node}.pfx", chain.Export(X509ContentType.Pkcs12, "dev-docker-mtls")!, CancellationToken.None).ConfigureAwait(false);
}

static CertificateRequest Request(string name, RSA key)
{
    return new CertificateRequest("CN=" + name, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
}

static async Task SaveAsync(string name, RSA key, X509Certificate2 certificate)
{
    var path = $"{Folder}/{name}.key";
    await File.WriteAllTextAsync(path, key.ExportRSAPrivateKeyPem(), CancellationToken.None).ConfigureAwait(false);
    if (!OperatingSystem.IsWindows())
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite);
    await File.WriteAllTextAsync($"{Folder}/{name}.crt", certificate.ExportCertificatePem(), CancellationToken.None).ConfigureAwait(false);
}

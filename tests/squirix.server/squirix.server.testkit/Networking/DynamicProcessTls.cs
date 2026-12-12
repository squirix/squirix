using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Assigns a test-only HTTPS identity and scopes process-client trust to its issuing authority.</summary>
internal static class DynamicProcessTls
{
    private const string ServerAuthentication = "1.3.6.1.5.5.7.3.1";
    private static readonly Lazy<Material> Certificates = new(CreateCertificates);

    private static readonly ConcurrentDictionary<int, byte> NativePorts = new();

    internal static void RegisterNativePort(int port)
    {
        if (!NativePorts.TryAdd(port, 0))
            throw new InvalidOperationException("The client listener already has a test TLS identity.");
    }

    internal static void ReleaseNativePort(int port) => _ = NativePorts.TryRemove(port, out _);

    internal static SslClientAuthenticationOptions? ForNativeEndpoint(Uri endpoint) =>
        endpoint.IsLoopback && NativePorts.ContainsKey(endpoint.Port) ? CreateClientOptions() : null;

    internal static SslClientAuthenticationOptions CreateClientOptions() =>
        new() { RemoteCertificateValidationCallback = Validate };

    internal static Task WriteCertificateAsync(string path, CancellationToken token) =>
        File.WriteAllBytesAsync(path, Certificates.Value.Pfx, token);

    private static bool Validate(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors errors)
    {
        _ = sender;
        _ = chain;
        if (certificate is not X509Certificate2 leaf || (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != SslPolicyErrors.None)
            return false;

        using var root = X509CertificateLoader.LoadCertificate(Certificates.Value.Root);
        using var scopedChain = new X509Chain();
        var policy = scopedChain.ChainPolicy;
        policy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        policy.RevocationMode = X509RevocationMode.NoCheck;
        policy.DisableCertificateDownloads = true;
        _ = policy.CustomTrustStore.Add(root);
        _ = policy.ApplicationPolicy.Add(new Oid(ServerAuthentication));
        return scopedChain.Build(leaf);
    }

    private static Material CreateCertificates()
    {
        using var caKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var authority = new CertificateRequest("CN=Squirix Dynamic Process CA", caKey, HashAlgorithmName.SHA256);
        authority.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        authority.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign, true));
        var start = TimeProvider.System.GetUtcNow().AddDays(-1);
        var end = start.AddDays(2);
        using var ca = authority.CreateSelfSigned(start, end);
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        names.AddIpAddress(IPAddress.IPv6Loopback);
        request.CertificateExtensions.Add(names.Build());
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid(ServerAuthentication)], false));
        using var leaf = request.Create(ca, start, end, Guid.NewGuid().ToByteArray());
        using var server = leaf.CopyWithPrivateKey(key);
        return new Material(ca.RawData, server.Export(X509ContentType.Pfx));
    }

    private sealed record Material(byte[] Root, byte[] Pfx);
}

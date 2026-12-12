using System;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks certificate verification for management, SDK, and Redis test channels.</summary>
public sealed class DynamicProcessCertificateTests
{
    /// <summary>Only the fixture CA is allowed to authenticate localhost, and hostname errors are still rejected.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RequiresAssignedAuthorityAndName(CancellationToken token)
    {
        using var directory = new TempDirectory("dynamic-process-tls");
        var path = PathKit.Combine(directory, "localhost.pfx");
        await DynamicProcessTls.WriteCertificateAsync(path, token);
        var flags = OperatingSystem.IsMacOS() ? X509KeyStorageFlags.DefaultKeySet : X509KeyStorageFlags.EphemeralKeySet;
        using var assigned = X509CertificateLoader.LoadPkcs12FromFile(path, null, flags);
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        var now = TimeProvider.System.GetUtcNow();
        using var foreign = request.CreateSelfSigned(now.AddMinutes(-1), now.AddMinutes(1));
        var verify = DynamicProcessTls.CreateClientOptions().RemoteCertificateValidationCallback!;

        _ = await Assert.That(verify(this, assigned, null, SslPolicyErrors.RemoteCertificateChainErrors)).IsTrue();
        _ = await Assert.That(verify(this, foreign, null, SslPolicyErrors.None)).IsFalse();
        _ = await Assert.That(verify(this, assigned, null, SslPolicyErrors.RemoteCertificateNameMismatch)).IsFalse();
    }
}

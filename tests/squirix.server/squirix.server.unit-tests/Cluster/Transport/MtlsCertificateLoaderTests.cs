using System;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Exceptions;

namespace Squirix.Server.UnitTests.Cluster.Transport;

/// <summary>Unit tests for cluster mTLS certificate loading.</summary>
[Immutable]
public sealed class MtlsCertificateLoaderTests : ServerUnitTestBase
{
    /// <summary>Ensures a node certificate that names its key usage without both TLS roles is rejected at startup.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LoadRejectsCertificateWithoutBothRoles(CancellationToken cancellationToken)
    {
        using var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        using var certificate = MtlsTestCertificateFactory.CreatePeerCertificateWithPurposes(bundle.Ca, "node-c", [MtlsCertificateIdentity.ServerAuthOid]);
        using var key = certificate.GetECDsaPrivateKey()!;
        var certPath = PathKit.Combine(bundle.RootDirectory, "server-only.crt");
        var keyPath = PathKit.Combine(bundle.RootDirectory, "server-only.key");
        FileKit.WriteAllText(certPath, certificate.ExportCertificatePem());
        FileKit.WriteAllText(keyPath, key.ExportPkcs8PrivateKeyPem());

        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPath = certPath,
            KeyPath = keyPath,
            InternalListenPort = 6104,
        };

        var ex = NodeExceptionAssert.For<InvalidOperationException>().Throws(options, static value => _ = MtlsCertificate.Load(value, 6001, true, "node-c"));
        _ = await Assert.That(ex.Message).Contains("must list both serverAuth and clientAuth", StringComparison.Ordinal);
    }

    /// <summary>Ensures untrusted node certificates are rejected.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LoadRejectsUntrustedNodeCertificate(CancellationToken cancellationToken)
    {
        using var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        using var untrustedKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var untrustedRequest = new CertificateRequest("CN=untrusted-node", untrustedKey, HashAlgorithmName.SHA256);
        using var untrustedCertificate = untrustedRequest.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
        var untrustedCertPath = PathKit.Combine(bundle.RootDirectory, "untrusted.crt");
        var untrustedKeyPath = PathKit.Combine(bundle.RootDirectory, "untrusted.key");
        FileKit.WriteAllText(untrustedCertPath, untrustedCertificate.ExportCertificatePem());
        FileKit.WriteAllText(untrustedKeyPath, untrustedKey.ExportPkcs8PrivateKeyPem());

        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPath = untrustedCertPath,
            KeyPath = untrustedKeyPath,
            InternalListenPort = 6103,
        };

        var ex = NodeExceptionAssert.For<InvalidOperationException>().Throws(options, static value => _ = MtlsCertificate.Load(value, 6001, true, "untrusted-node"));
        _ = await Assert.That(ex.Message).Contains("does not chain", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Ensures PEM loading works for trusted test certificates with ECDSA and RSA keys.</summary>
    /// <param name="rsaNodeKey">Whether the node certificate key is RSA instead of ECDSA.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LoadsPemNodeCertificateAndTrustAnchor(bool rsaNodeKey, CancellationToken cancellationToken)
    {
        using var bundle = await MtlsTestCertificateFactory.CreateAsync(rsaNodeKey, cancellationToken);
        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPath = bundle.CertPath,
            KeyPath = bundle.KeyPath,
            InternalListenPort = 6102,
        };

        using var material = MtlsCertificate.Load(options, 6001, true, "node-a");

        _ = await Assert.That(material.Enabled).IsTrue();
        var nodeCertificate = await Assert.That(material.NodeCertificate).IsNotNull();
        _ = await Assert.That(nodeCertificate.HasPrivateKey).IsTrue();
    }

    /// <summary>Ensures PFX loading works for trusted test certificates.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LoadsPfxNodeCertificateAndTrustAnchor(CancellationToken cancellationToken)
    {
        using var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPfxPath = bundle.PfxPath,
            InternalListenPort = 6101,
        };

        using var material = MtlsCertificate.Load(options, 6001, true, "node-a");

        _ = await Assert.That(material.Enabled).IsTrue();
        var nodeCertificate = await Assert.That(material.NodeCertificate).IsNotNull();
        _ = await Assert.That(material.TrustAnchor).IsNotNull();
        _ = await Assert.That(nodeCertificate.HasPrivateKey).IsTrue();
    }

    /// <summary>Ensures a PEM node key cannot be exported once loaded.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="SkipTestException">Thrown when the platform ignores the key export flag.</exception>
    [Test]
    public async Task PemNodeKeyIsNotExportable(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsWindows())
            throw new SkipTestException("Only Windows enforces the key export flag.");

        using var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPath = bundle.CertPath,
            KeyPath = bundle.KeyPath,
            InternalListenPort = 6105,
        };

        using var material = MtlsCertificate.Load(options, 6001, true, "node-a");

        var nodeCertificate = await Assert.That(material.NodeCertificate).IsNotNull();
        _ = NodeExceptionAssert.For<CryptographicException>().Throws(nodeCertificate, static value => _ = value.Export(X509ContentType.Pkcs12));
    }

    /// <summary>Ensures a PFX node key cannot be exported once loaded.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <exception cref="SkipTestException">Thrown when the platform ignores the key export flag.</exception>
    [Test]
    public async Task PfxNodeKeyIsNotExportable(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsWindows())
            throw new SkipTestException("Only Windows enforces the key export flag.");

        using var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var options = new MtlsOptions
        {
            CaPath = bundle.CaPath,
            CertPfxPath = bundle.PfxPath,
            InternalListenPort = 6106,
        };

        using var material = MtlsCertificate.Load(options, 6001, true, "node-a");

        var nodeCertificate = await Assert.That(material.NodeCertificate).IsNotNull();
        _ = NodeExceptionAssert.For<CryptographicException>().Throws(nodeCertificate, static value => _ = value.Export(X509ContentType.Pkcs12));
    }

    /// <summary>Ensures standalone topology returns an empty material instance.</summary>
    [Test]
    public async Task ReturnsDisabledWhenMaterialMissing()
    {
        var material = MtlsCertificate.Load(new MtlsOptions(), 6001, false);

        _ = await Assert.That(material.Enabled).IsFalse();
    }
}

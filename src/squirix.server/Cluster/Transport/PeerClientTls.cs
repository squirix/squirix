using System;
using System.Net.Security;

namespace Squirix.Server.Cluster.Transport;

/// <summary>Provides the shared local client identity for mutually authenticated peer protocols.</summary>
internal static class PeerClientTls
{
    internal static SslClientAuthenticationOptions Create(
        string host, MtlsCertificate material, SslApplicationProtocol protocol, RemoteCertificateValidationCallback verifyServer)
    {
        var cert = material.NodeCertificate!;
        return new SslClientAuthenticationOptions
        {
            TargetHost = host,
            ClientCertificates = [cert],
            ClientCertificateContext = OperatingSystem.IsWindows() ? null : SslStreamCertificateContext.Create(cert, null, true),
            ApplicationProtocols = [protocol],
            RemoteCertificateValidationCallback = verifyServer,
        };
    }
}

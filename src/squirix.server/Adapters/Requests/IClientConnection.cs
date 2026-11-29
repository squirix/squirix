using System.Net;

namespace Squirix.Server.Adapters.Requests;

/// <summary>Connection information available to authentication and admission callbacks.</summary>
internal interface IClientConnection
{
    string ConnectionId { get; }

    IPEndPoint? LocalEndPoint { get; }

    IPEndPoint? RemoteEndPoint { get; }

    void RequestClose();
}

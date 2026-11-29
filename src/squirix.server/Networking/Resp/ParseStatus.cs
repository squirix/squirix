namespace Squirix.Server.Networking.Resp;

internal enum ParseStatus
{
    /// <summary>A complete request is available.</summary>
    Done = 0,

    /// <summary>The current buffer contains no complete request.</summary>
    NeedMoreData = 1,

    /// <summary>The input violates RESP framing or size limits.</summary>
    Invalid = 2,

    /// <summary>The transport closed at a frame boundary.</summary>
    EndOfStream = 3,
}

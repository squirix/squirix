namespace Squirix.Server.Runtime.Contracts;

/// <summary>What an admitted RESP connection can do with this key.</summary>
internal enum RespSlotRouteKind : byte
{
    /// <summary>Try the command on the local Raft leader.</summary>
    Local = 0,

    /// <summary>Use a different leader for the whole slot.</summary>
    Moved = 1,

    /// <summary>Use the target once for an activated key in a split slot.</summary>
    Ask = 2,

    /// <summary>The key's authority is temporarily unavailable.</summary>
    Retry = 3,
}

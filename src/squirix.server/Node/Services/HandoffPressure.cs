using System;

namespace Squirix.Server.Node.Services;

/// <summary>Signals that can limit background rebalance work.</summary>
[Flags]
internal enum HandoffPressure
{
    /// <summary>No observed pressure.</summary>
    None = 0,

    /// <summary>Foreground reads or writes are waiting.</summary>
    Foreground = 1,

    /// <summary>Majority contact is lost or a handoff step must be retried.</summary>
    Quorum = 2,

    /// <summary>Journal or local Raft I/O is slow.</summary>
    Storage = 4,

    /// <summary>A member or the local process is under memory pressure.</summary>
    Memory = 8,

    /// <summary>The process is using most of its CPU capacity.</summary>
    Cpu = 16,

    /// <summary>Storage refused an append or the journal reached its high water mark.</summary>
    StorageBlocked = 32,

    /// <summary>Apply or follower work is behind while the leader retains majority contact.</summary>
    Backlog = 64,
}

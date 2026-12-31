using Squirix.Server.Storage.Journaling.Ready;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Exposes the ready queue only when the coordinator owns block-format recovery and the matching writer.</summary>
internal interface IWalReadySource
{
    WalReadyQueue? ReadyQueue { get; }
}

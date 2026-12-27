namespace Squirix.Server.Runtime.Contracts;

internal enum RangeTransferStep : byte
{
    /// <summary>Freeze the source interval.</summary>
    Freeze = 1,

    /// <summary>Stage the next image fragment.</summary>
    Chunk = 2,

    /// <summary>Seal the complete staged image.</summary>
    Seal = 3,

    /// <summary>Install the sealed image at the destination.</summary>
    Activate = 4,

    /// <summary>Publish the ownership change.</summary>
    Publish = 5,

    /// <summary>Retire the old owner after publication.</summary>
    Retire = 6,

    /// <summary>Cancel the pending transition.</summary>
    Abort = 7,

    /// <summary>Remove the source fence after cancellation.</summary>
    ReleaseFence = 8,
}

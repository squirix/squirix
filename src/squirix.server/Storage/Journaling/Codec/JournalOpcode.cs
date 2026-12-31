namespace Squirix.Server.Storage.Journaling.Codec;

/// <summary>Binary journal frame opcodes.</summary>
/// <remarks>The values are the on-disk byte for each supported operation; a frame that carries an unassigned value fails decoding.</remarks>
internal enum JournalOpcode
{
    /// <summary>Put operation.</summary>
    Put = 1,

    /// <summary>Remove operation.</summary>
    Remove = 2,

    /// <summary>Put with a length-prefixed victim key in the same namespace.</summary>
    PutWithEviction = 7,
}

using System;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using ArmAes = System.Runtime.Intrinsics.Arm.Aes;
using X86Aes = System.Runtime.Intrinsics.X86.Aes;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Computes the 64-bit GxHash variant used by storage checkpoints.</summary>
/// <remarks>The round keys are defined by the <see href="https://github.com/ogxd/gxhash/tree/main/article">GxHash algorithm</see>.</remarks>
internal static class GxHash
{
    private const int BlockSize = 16;
    private const int GroupSize = 8 * BlockSize;

    private static readonly Vector128<byte> CombineFirst = Vector128.Create(0x89C222E5FC3BC28EUL, 0xF2784542B09D3E21UL).AsByte();
    private static readonly Vector128<byte> CombineSecond = Vector128.Create(0xCB6B2E9B03FCE279UL, 0x39136BD9B361DC58UL).AsByte();
    private static readonly Vector128<byte> FinishFirst = Vector128.Create(0x8F2F35DB713B01D0UL, 0x85459F85AF163956UL).AsByte();
    private static readonly Vector128<byte> FinishSecond = Vector128.Create(0x92CFA39C1DE09647UL, 0xB89C054F3DD99ACAUL).AsByte();
    private static readonly Vector128<byte> FinishLast = Vector128.Create(0x5544B1B7C78B122BUL, 0xD0012E32A689D2B7UL).AsByte();

    internal static bool IsAccelerated => X86Aes.IsSupported || ArmAes.IsSupported;

    internal static ulong Compute(ReadOnlySpan<byte> key, long seed)
    {
        var state = FoldMessage(key);
        var seedBlock = Vector128.Create(ulong.CreateTruncating(seed), 0UL).AsByte();
        state = Round(state, seedBlock);
        state = Round(state, FinishFirst);
        state = Round(state, FinishSecond);
        return LastRound(state, FinishLast).AsUInt64().ToScalar();
    }

    private static Vector128<byte> FoldMessage(ReadOnlySpan<byte> key)
    {
        if (key.Length <= BlockSize)
            return PadBlock(key);

        // The persisted variant handles a partial prefix before consuming full blocks.
        var prefixLength = key.Length % BlockSize;
        Vector128<byte> state;
        if (prefixLength == 0)
        {
            state = ReadBlock(key);
            prefixLength = BlockSize;
        }
        else
        {
            state = PadBlock(key[..prefixLength]);
        }

        var blocks = key[prefixLength..];
        if (key.Length > 2 * BlockSize && key.Length <= 3 * BlockSize)
            return Combine(state, Combine(ReadBlock(blocks), ReadBlock(blocks[BlockSize..])));

        while (blocks.Length >= GroupSize)
        {
            state = Combine(state, FoldGroup(blocks));
            blocks = blocks[GroupSize..];
        }

        while (!blocks.IsEmpty)
        {
            state = Combine(state, ReadBlock(blocks));
            blocks = blocks[BlockSize..];
        }

        return state;
    }

    private static Vector128<byte> FoldGroup(ReadOnlySpan<byte> blocks)
    {
        var state = ReadBlock(blocks);
        for (var offset = BlockSize; offset < GroupSize; offset += BlockSize)
            state = Round(state, ReadBlock(blocks[offset..]));
        return state;
    }

    private static Vector128<byte> PadBlock(ReadOnlySpan<byte> prefix)
    {
        if (prefix.Length == BlockSize)
            return ReadBlock(prefix) + Vector128.Create(byte.CreateTruncating(BlockSize));

        Span<byte> block = stackalloc byte[BlockSize];
        block.Clear();
        prefix.CopyTo(block);
        return ReadBlock(block) + Vector128.Create(byte.CreateTruncating(prefix.Length));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector128<byte> ReadBlock(ReadOnlySpan<byte> bytes) => Vector128.Create<byte>(bytes);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector128<byte> Combine(Vector128<byte> state, Vector128<byte> block)
    {
        var key = Round(Round(block, CombineFirst), CombineSecond);
        return LastRound(state, key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector128<byte> Round(Vector128<byte> state, Vector128<byte> key) =>
        X86Aes.IsSupported
            ? X86Aes.Encrypt(state, key)
            : ArmAes.MixColumns(ArmAes.Encrypt(state, Vector128<byte>.Zero)) ^ key;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector128<byte> LastRound(Vector128<byte> state, Vector128<byte> key) =>
        X86Aes.IsSupported ? X86Aes.EncryptLast(state, key) : ArmAes.Encrypt(state, Vector128<byte>.Zero) ^ key;
}

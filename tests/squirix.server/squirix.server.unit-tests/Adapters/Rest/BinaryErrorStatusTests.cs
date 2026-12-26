using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Attributes;
using Squirix.Server.Errors;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Adapters.Rest;

/// <summary>Covers binary status projection for <see cref="SquirixException" />.</summary>
[Immutable]
public sealed class BinaryErrorStatusTests : ServerUnitTestBase
{
    /// <summary>Gets theory rows for the explicit binary error status switch arms.</summary>
    public static IEnumerable<(SquirixErrorCode Code, int ExpectedStatus)> StatusCodeCases()
    {
        yield return (SquirixErrorCode.InvalidCacheKey, Unsafe.BitCast<FrameStatus, int>(FrameStatus.InvalidArgument));
        yield return (SquirixErrorCode.InvalidEntryTags, Unsafe.BitCast<FrameStatus, int>(FrameStatus.InvalidArgument));
        yield return (SquirixErrorCode.OperationIdRequired, Unsafe.BitCast<FrameStatus, int>(FrameStatus.InvalidArgument));
        yield return (SquirixErrorCode.OperationIdInvalidFormat, Unsafe.BitCast<FrameStatus, int>(FrameStatus.InvalidArgument));
        yield return (SquirixErrorCode.OperationIdTooLong, Unsafe.BitCast<FrameStatus, int>(FrameStatus.InvalidArgument));
        yield return (SquirixErrorCode.OperationIdReuseMismatch, Unsafe.BitCast<FrameStatus, int>(FrameStatus.FailedPrecondition));
        yield return (SquirixErrorCode.PayloadTooLarge, Unsafe.BitCast<FrameStatus, int>(FrameStatus.ResourceExhausted));
        yield return (SquirixErrorCode.TooManyRequests, Unsafe.BitCast<FrameStatus, int>(FrameStatus.ResourceExhausted));
        yield return (SquirixErrorCode.MemoryPressure, Unsafe.BitCast<FrameStatus, int>(FrameStatus.ResourceExhausted));
        yield return (SquirixErrorCode.JournalDiskQuota, Unsafe.BitCast<FrameStatus, int>(FrameStatus.ResourceExhausted));
        yield return (SquirixErrorCode.CommitOutcomeUnknown, Unsafe.BitCast<FrameStatus, int>(FrameStatus.Unavailable));
        yield return (SquirixErrorCode.None, Unsafe.BitCast<FrameStatus, int>(FrameStatus.Internal));
    }

    /// <summary>Maps each rewritten status arm to the expected binary status.</summary>
    /// <param name="code">Stable squirix error code.</param>
    /// <param name="expectedStatus">Expected binary status.</param>
    [Test]
    [MethodDataSource(nameof(StatusCodeCases))]
    public async Task BinaryErrorsMapStatusCodes(SquirixErrorCode code, int expectedStatus)
    {
        var exception = new SquirixException(code, "ErrorName", "detail");
        var result = BinaryResponse.FromError(exception);

        _ = await Assert.That(Unsafe.BitCast<FrameStatus, int>(result.Status)).IsEqualTo(expectedStatus);
    }
}

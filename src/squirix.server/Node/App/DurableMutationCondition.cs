using Squirix.Server.Attributes;

namespace Squirix.Server.Node.App;

[Immutable]
internal readonly record struct DurableMutationCondition<TResult>
{
    private DurableMutationCondition(bool shouldApply, TResult? skipResult, JournalGrowth growth = default)
    {
        ShouldApply = shouldApply;
        SkipResult = skipResult;
        Growth = growth;
    }

    internal JournalGrowth Growth { get; }

    internal bool ShouldApply { get; }

    /// <summary>Gets the result returned when <see cref="ShouldApply" /> is false.</summary>
    internal TResult? SkipResult { get; }

    internal static DurableMutationCondition<TResult> Apply() => new(true, default);

    internal static DurableMutationCondition<TResult> Apply(JournalGrowth growth) => new(true, default, growth);

    internal static DurableMutationCondition<TResult> Skip(TResult result) => new(false, result);
}

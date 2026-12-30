using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Core;

namespace Squirix.Server.TestKit.Diagnostics;

/// <summary>Retains the latest events of one test and renders them only when the test fails.</summary>
/// <typeparam name="T">The event captured at the observation point.</typeparam>
internal sealed class FailureTrace<T>
{
    private const int Capacity = 128;
    private readonly Queue<T> _events = new();
    private readonly Func<T, string> _format;
    private readonly Lock _gate = new();
    private int _dropped;
    private Action<string>? _fallback;

    internal FailureTrace(Func<T, string> format)
    {
        _format = format;
    }

    internal static FailureTrace<T> For(TestContext test, Func<T, string> format)
    {
        var key = typeof(FailureTrace<T>).FullName!;
        lock (test.Lock)
        {
            if (test.StateBag.TryGetValue<FailureTrace<T>>(key, out var existing))
                return existing;

            var trace = new FailureTrace<T>(format);
            test.StateBag[key] = trace;
            if (test.Events.OnTestEnd is { } end)
            {
                end.Add(
                    (_, context) =>
                    {
                        trace.Finish(context.Output.WriteLine, context.Execution.Result?.State ?? TestState.Failed);
                        return ValueTask.CompletedTask;
                    },
                    0);
            }
            else
            {
                trace._fallback = test.Output.WriteLine;
            }

            return trace;
        }
    }

    internal void Record(T item)
    {
        if (_fallback != null)
        {
            _fallback(_format(item));
            return;
        }

        lock (_gate)
        {
            if (_events.Count == Capacity)
            {
                _ = _events.Dequeue();
                _dropped++;
            }

            _events.Enqueue(item);
        }
    }

    internal void Finish(Action<string> write, TestState state)
    {
        T[] items;
        int dropped;
        lock (_gate)
        {
            items = state is TestState.Failed or TestState.Timeout or TestState.Cancelled ? [.. _events] : [];
            dropped = _dropped;
            _events.Clear();
            _dropped = 0;
        }

        if (items.Length > 0 && dropped > 0)
            write($"Earlier events omitted: {dropped}");
        foreach (var item in items)
            write(_format(item));
    }
}

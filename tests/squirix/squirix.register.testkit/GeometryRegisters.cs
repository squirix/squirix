using System;
using System.IO;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.Transport;

namespace Squirix.RegisterTestKit;

/// <summary>Records one SDK history through both transitions, preserving retries and failed calls.</summary>
[UsedImplicitly]
internal sealed class GeometryRegisters
{
    private readonly RegisterHistory _history;
    private readonly ICache<long> _writer;
    private readonly ICache<long> _reader;
    private long _value;

    private GeometryRegisters(ICache<long> writer, ICache<long> reader, string[] keys)
    {
        _writer = writer;
        _reader = reader;
        _history = RegisterWorkload.Capture(writer, reader, keys).History;
    }

    internal long Position => _history.EventCount;

    internal static async Task<RegisterHistory> RunAsync(
        Uri seed,
        SslClientAuthenticationOptions tls,
        string[] keys,
        string path,
        Func<GeometryRegisters, Task> scenario,
        CancellationToken token)
    {
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(seed);
        await using var first = await SquirixClient.ConnectAsync(options, tls, token);
        await using var second = await SquirixClient.ConnectAsync(options, tls, token);
        const string cache = "geometry-history";
        var registers = new GeometryRegisters(await first.GetCacheAsync<long>(cache, token), await second.GetCacheAsync<long>(cache, token), keys);
        Exception? failure = null;
        try
        {
            await registers.VerifyAsync(token);
            await scenario(registers);
        }
        catch (Exception error)
        {
            failure = error;
            throw;
        }
        finally
        {
            await RegisterHistoryFile.SaveAfterAsync(Task.CompletedTask, failure, (path, registers._history));
        }

        var violations = await RegisterHistoryFile.CheckAsync(path, token);
        return violations.Count == 0
            ? registers._history
            : throw new InvalidDataException(string.Join(Environment.NewLine, violations));
    }

    internal async Task VerifyAsync(CancellationToken token)
    {
        foreach (var key in _history.Keys)
        {
            await _history.WriteRegisterAsync(_writer, key, ++_value, token);
            var read = await _history.ReadRegisterAsync(_reader, key, token);
            if (!read.Found || read.Value != _value)
                throw new InvalidDataException("An acknowledged geometry write was not visible.");
        }
    }

    internal async Task ExerciseFenceAsync(Func<Task> release, CancellationToken token)
    {
        // Begin independent calls while the owner is fenced. Join them before issuing a later call on either client.
        var pending = new Task[2 * _history.Keys.Length];
        var index = 0;
        foreach (var key in _history.Keys)
        {
            pending[index++] = ObserveCallAsync(_history.WriteRegisterAsync(_writer, key, ++_value, token));
            pending[index++] = ObserveCallAsync(_history.ReadRegisterAsync(_reader, key, token));
        }

        try
        {
            await release();
        }
        finally
        {
            await Task.WhenAll(pending);
        }
    }

    private static async Task ObserveCallAsync(Task call)
    {
        try
        {
            await call;
        }
        catch (Exception error) when (error is CommitOutcomeUnknownException ||
            (error is SquirixTransportException failure && RegisterWorkload.ExpectedFailure(failure)))
        {
            // RegisterCapture retains the outcome for the complete search.
        }
    }
}

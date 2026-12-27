using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;

namespace Squirix.E2EBenchmarks.Cache;

/// <summary>Counts request paths and idempotency refusals over the measured cluster workload.</summary>
internal sealed class ReplicatedRoutingSamples : IDisposable
{
    private const string DirectInstrument = "squirix_native_direct_requests_total";
    private const string ForwardInstrument = "squirix_owner_forwards_total";
    private const string RefusalsInstrument = "squirix_replication_idempotency_refusals_total";
    private const string RespRedirectsInstrument = "squirix_resp_cluster_redirects_total";
    private const string RespRequestsInstrument = "squirix_resp_cluster_requests_total";
    private long _direct;
    private long _forwards;

    private MeterListener? _listener;
    private long _redirects;
    private long _refusals;
    private long _requests;

    internal long Direct => Interlocked.Read(ref _direct);

    internal long Forwards => Interlocked.Read(ref _forwards);

    internal long Refusals => Interlocked.Read(ref _refusals);

    internal long RespRedirects => Interlocked.Read(ref _redirects);

    internal long RespRequests => Interlocked.Read(ref _requests);

    public void Dispose()
    {
        _listener?.Dispose();
        _listener = null;
    }

    internal void Start()
    {
        var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, meterListener) =>
            {
                if (string.Equals(instrument.Name, RefusalsInstrument, StringComparison.Ordinal) || string.Equals(instrument.Name, ForwardInstrument, StringComparison.Ordinal) ||
                    string.Equals(instrument.Name, DirectInstrument, StringComparison.Ordinal) ||
                    string.Equals(instrument.Name, RespRequestsInstrument, StringComparison.Ordinal) ||
                    string.Equals(instrument.Name, RespRedirectsInstrument, StringComparison.Ordinal))
                    meterListener.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(Record);
        listener.Start();
        _listener = listener;
    }

    private void Record(Instrument instrument, long measurement, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
    {
        if (string.Equals(instrument.Name, DirectInstrument, StringComparison.Ordinal))
            _ = Interlocked.Add(ref _direct, measurement);
        else if (string.Equals(instrument.Name, ForwardInstrument, StringComparison.Ordinal))
            _ = Interlocked.Add(ref _forwards, measurement);
        else if (string.Equals(instrument.Name, RespRequestsInstrument, StringComparison.Ordinal))
            _ = Interlocked.Add(ref _requests, measurement);
        else if (string.Equals(instrument.Name, RespRedirectsInstrument, StringComparison.Ordinal))
            _ = Interlocked.Add(ref _redirects, measurement);
        else
            _ = Interlocked.Add(ref _refusals, measurement);
    }
}

using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;

namespace Squirix.E2ETests.Cluster;

/// <summary>One auto-reset timer per load lane. The Windows timer tick can exceed a whole offer interval.</summary>
[SupportedOSPlatform("windows")]
internal sealed partial class PlacementTimer : WaitHandle
{
    internal PlacementTimer()
    {
        const uint highResolution = 2;
        const uint synchronizeAndModify = 0x00100002;
        SafeWaitHandle = CreateWaitableTimerExW(0, 0, highResolution, synchronizeAndModify);
        if (SafeWaitHandle.IsInvalid)
            throw new Win32Exception(Marshal.GetLastPInvokeError());
    }

    internal async Task DelayAsync(TimeSpan delay, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var relative = -Math.Max(1L, delay.Ticks);
        if (SetWaitableTimer(SafeWaitHandle, in relative, 0, 0, 0, 0) == 0)
            throw new Win32Exception(Marshal.GetLastPInvokeError());

        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registration = ThreadPool.RegisterWaitForSingleObject(
            this,
            static (state, _) =>
            {
                if (state is TaskCompletionSource signal)
                    signal.SetResult();
            },
            ready,
            Timeout.Infinite,
            true);
        try
        {
            await ready.Task.WaitAsync(token);
        }
        finally
        {
            _ = registration.Unregister(null);
        }
    }

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    private static partial SafeWaitHandle CreateWaitableTimerExW(nint attributes, nint name, uint flags, uint access);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
    private static partial int SetWaitableTimer(SafeWaitHandle timer, in long due, int period, nint callback, nint state, int resume);
}

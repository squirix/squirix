using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin.Staging;

namespace Squirix.Server.Acorin.Disk;

internal sealed class ExtentLog : IDisposable
{
    internal const int ExtentBytes = 4 << 20;
    private readonly Lock _append = new();
    private readonly long _baseOffset;
    private readonly Action? _beforeFlush;
    private readonly List<Extent> _extents = [];
    private readonly object _lifetime = new();

    private readonly string _stem;
    private readonly Writer _writer;

    private Extent? _active;
    private bool _closed;
    private long _end;
    private Exception? _failure;
    private long _lastTicket;
    private int _readers;

    internal ExtentLog(string stem, long baseOffset, Writer writer, Action? beforeFlush = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(baseOffset);
        _stem = stem;
        _baseOffset = _end = baseOffset;
        _writer = writer;
        _beforeFlush = beforeFlush;
    }

    internal Action? AfterExtentWrite { get; set; }

    internal bool HasCapacityFailure => Volatile.Read(ref _failure) is IOException error && ScratchCapacityException.IsSpaceExhausted(error);

    internal bool HasFailure => Volatile.Read(ref _failure) != null;

    public void Dispose() => Close(false);

    internal void CheckFailure()
    {
        if (Volatile.Read(ref _failure) is { } error)
            ExceptionDispatchInfo.Throw(error);
    }

    internal void CheckWriteFailure()
    {
        if (Volatile.Read(ref _failure) is not { } error)
            return;

        if (error is IOException io && ScratchCapacityException.IsSpaceExhausted(io))
            throw new ScratchCapacityException(io, true);

        ExceptionDispatchInfo.Throw(error);
    }

    internal void Close(bool discardPartial, Action<string>? deleteFile = null)
    {
        var interrupted = false;
        try
        {
            lock (_append)
            {
                lock (_lifetime)
                {
                    if (_closed)
                        return;

                    _closed = true;
                    while (_readers != 0)
                        WaitUninterruptibly(_lifetime, ref interrupted);
                }

                Exception? error = null;
                try
                {
                    if (discardPartial)
                        Drain(ref interrupted);
                    else
                        SyncCore(ref interrupted);
                }
                catch (Exception failure)
                {
                    error = failure;
                }

                foreach (var extent in CollectionsMarshal.AsSpan(_extents))
                {
                    try
                    {
                        extent.Retire(deleteFile);
                    }
                    catch (Exception failure)
                    {
                        error ??= failure;
                    }
                }

                _active = null;
                _extents.Clear();
                if (error != null)
                    ExceptionDispatchInfo.Throw(error);
            }
        }
        finally
        {
            if (interrupted)
                Thread.CurrentThread.Interrupt();
        }
    }

    internal void ReadExactly(long logicalOffset, Span<byte> destination)
    {
        lock (_lifetime)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            CheckFailure();
            var end = Volatile.Read(ref _end);
            if (logicalOffset < _baseOffset || logicalOffset > end || destination.Length > end - logicalOffset)
                throw new EndOfStreamException("The extent range has not been appended.");

            _readers++;
        }

        try
        {
            var relative = logicalOffset - _baseOffset;
            while (!destination.IsEmpty)
            {
                Extent extent;
                lock (_lifetime)
                    extent = _extents[int.CreateChecked(relative / ExtentBytes)];

                var position = int.CreateTruncating(relative % ExtentBytes);
                var length = Math.Min(destination.Length, ExtentBytes - position);
                extent.ReadExactly(position, destination[..length]);
                relative += length;
                destination = destination[length..];
            }
        }
        finally
        {
            lock (_lifetime)
            {
                if (--_readers == 0 && _closed)
                    Monitor.PulseAll(_lifetime);
            }
        }
    }

    internal void Sync(ref bool interrupted)
    {
        lock (_append)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            SyncCore(ref interrupted);
        }
    }

    internal void Write(long logicalOffset, ReadOnlySpan<byte> value, ReadOnlySpan<byte> prefix = default)
    {
        lock (_append)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            CheckWriteFailure();
            if (logicalOffset != _end)
                throw new InvalidOperationException("Extent appends must be contiguous and ordered.");

            var end = checked(logicalOffset + prefix.Length + value.Length);
            var original = (Active: _active, Length: _active?.Length ?? 0, _extents.Count);
            try
            {
                // Both parts share one rollback point and become visible together.
                Append(prefix);
                Append(value);
                Volatile.Write(ref _end, end);
            }
            catch (IOException error) when (!HasFailure && ScratchCapacityException.IsSpaceExhausted(error))
            {
                RollbackAppend(original, error);
                throw new ScratchCapacityException(error, HasCapacityFailure);
            }
            catch (Exception error)
            {
                Fault(error);
                throw;
            }
        }
    }

    private static void WaitUninterruptibly(object gate, ref bool interrupted)
    {
        try
        {
            _ = Monitor.Wait(gate);
        }
        catch (ThreadInterruptedException)
        {
            interrupted = true;
        }
    }

    private void Append(ReadOnlySpan<byte> bytes)
    {
        while (!bytes.IsEmpty)
        {
            var extent = _active ??= OpenExtent();
            var length = Math.Min(bytes.Length, ExtentBytes - extent.Length);
            extent.Append(bytes[..length], AfterExtentWrite);
            bytes = bytes[length..];
            if (extent.Length != ExtentBytes)
                continue;
            _lastTicket = _writer.Enqueue(this, extent);
            _active = null;
        }
    }

    private void Drain(ref bool interrupted)
    {
        _writer.Drain(_lastTicket, ref interrupted);
        CheckFailure();
    }

    private void Fault(Exception error) => _ = Interlocked.CompareExchange(ref _failure, error, null);

    private Extent OpenExtent()
    {
        var path = $"{_stem}.ext-{_extents.Count:x8}";
        var mirror = _writer.RentAvailableAppendMirror();
        Extent? extent = null;
        try
        {
            extent = new Extent(path, mirror, _writer, _beforeFlush);
            lock (_lifetime)
                _extents.Add(extent);

            return extent;
        }
        catch
        {
            if (extent != null)
                extent.Retire(null);
            else if (mirror != null)
                _writer.ReturnAppendMirror();

            throw;
        }
    }

    private void RollbackAppend((Extent? Active, int Length, int Count) original, IOException writeError)
    {
        var interrupted = false;
        try
        {
            // New extents stay outside the published range until the entire append succeeds.
            _writer.Drain(_lastTicket, ref interrupted);
            for (var index = _extents.Count - 1; index >= original.Count; index--)
            {
                _extents[index].Retire(null);
                lock (_lifetime)
                    _extents.RemoveAt(index);
            }

            original.Active?.Rewind(original.Length);
            _active = original.Active;
        }
        catch (Exception error)
        {
            var failure = new IOException("Acorin could not roll back an extent append.", new AggregateException(writeError, error));
            Fault(failure);
            throw failure;
        }
        finally
        {
            if (interrupted)
                Thread.CurrentThread.Interrupt();
        }
    }

    private void SyncCore(ref bool interrupted)
    {
        // Even on failure, Drain waits until this log's last issued flush has released its handle.
        Drain(ref interrupted);
        if (_active is not { Length: > 0 } extent)
            return;

        try
        {
            extent.FlushPartial();
            CheckFailure();
        }
        catch (Exception error)
        {
            Fault(error);
            throw;
        }
    }

    internal sealed class Extent
    {
        private readonly Action? _beforeFlush;
        private readonly SafeFileHandle _handle;
        private readonly object _mirrorGate = new();
        private readonly string _path;
        private readonly Writer _writer;
        private int _fileReaders;
        private bool _flushed;
        private byte[]? _mirror;
        private bool _ownsAppendMirror;

        internal Extent(string path, byte[]? mirror, Writer writer, Action? beforeFlush)
        {
            _path = path;
            _writer = writer;
            _beforeFlush = beforeFlush;
            _mirror = mirror;
            _ownsAppendMirror = mirror != null;
            _handle = ScratchFile.OpenPrivate(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, FileOptions.RandomAccess);
        }

        internal int Length { get; private set; }

        internal void Append(ReadOnlySpan<byte> bytes, Action? afterWrite)
        {
            var position = Length;
            RandomAccess.Write(_handle, bytes, position);
            afterWrite?.Invoke();
            lock (_mirrorGate)
            {
                if (_mirror is { } buffer)
                    bytes.CopyTo(buffer.AsSpan(position));

                Length = position + bytes.Length;
            }
        }

        internal void Flush()
        {
            var flushed = false;
            try
            {
                if (_mirror == null)
                    StageFlushMirror();

                FlushPartial();
                flushed = true;
            }
            finally
            {
                ReleaseMirror(flushed);
            }
        }

        internal void FlushPartial()
        {
            _beforeFlush?.Invoke();
            RandomAccess.FlushToDisk(_handle);
        }

        internal void ReadExactly(int position, Span<byte> destination)
        {
            bool trackReader;
            lock (_mirrorGate)
            {
                if (_mirror is { } buffer)
                {
                    buffer.AsSpan(position, destination.Length).CopyTo(destination);
                    return;
                }

                trackReader = !_flushed;
                if (trackReader)
                    _fileReaders++;
            }

            try
            {
                ReadFileExactly(position, destination);
            }
            finally
            {
                if (trackReader)
                {
                    lock (_mirrorGate)
                    {
                        if (--_fileReaders == 0)
                            Monitor.PulseAll(_mirrorGate);
                    }
                }
            }
        }

        internal void Retire(Action<string>? deleteFile)
        {
            ReleaseMirror(false);
            _handle.Dispose();
            (deleteFile ?? File.Delete)(_path);
        }

        internal void Rewind(int length)
        {
            RandomAccess.SetLength(_handle, length);
            lock (_mirrorGate)
            {
                Length = length;
                _flushed = false;
            }
        }

        private void ReadFileExactly(int position, Span<byte> destination)
        {
            while (!destination.IsEmpty)
            {
                var bytes = RandomAccess.Read(_handle, destination, position);
                if (bytes == 0)
                    throw new EndOfStreamException("An extent ended before its published logical range.");

                position += bytes;
                destination = destination[bytes..];
            }
        }

        private void ReleaseMirror(bool flushed)
        {
            bool ownsAppendMirror;
            lock (_mirrorGate)
            {
                _flushed = flushed;
                _mirror = null;
                ownsAppendMirror = _ownsAppendMirror;
                _ownsAppendMirror = false;
            }

            if (ownsAppendMirror)
                _writer.ReturnAppendMirror();
        }

        private void StageFlushMirror()
        {
            var buffer = _writer.RentFlushMirror();
            ReadFileExactly(0, buffer.AsSpan(0, Length));

            lock (_mirrorGate)
            {
                _mirror = buffer;

                // Only file reads issued before the mirror was published can overlap this fence.
                while (_fileReaders != 0)
                    _ = Monitor.Wait(_mirrorGate);
            }
        }
    }

    internal sealed class Writer : IDisposable
    {
        private const int PendingLimit = 4;

        private readonly object _gate = new();
        private readonly Queue<Work> _queue = new(PendingLimit);
        private readonly Thread _thread;

        private byte[]? _appendMirror;
        private bool _appendMirrorInUse;
        private long _completed;
        private byte[]? _flushMirror;
        private long _issued;
        private int _pending;
        private bool _stopping;

        internal Writer()
        {
            _thread = new Thread(Run) { IsBackground = true, Name = "acorin-extent-flush" };
            _thread.Start();
        }

        public void Dispose()
        {
            Stop();
            var interrupted = false;
            try
            {
                while (true)
                {
                    try
                    {
                        _thread.Join();
                        break;
                    }
                    catch (ThreadInterruptedException)
                    {
                        interrupted = true;
                    }
                }

                lock (_gate)
                {
                    _appendMirror = null;
                    _flushMirror = null;
                }
            }
            finally
            {
                if (interrupted)
                    Thread.CurrentThread.Interrupt();
            }
        }

        internal void Drain(long ticket, ref bool interrupted)
        {
            lock (_gate)
            {
                while (_completed < ticket)
                    WaitUninterruptibly(_gate, ref interrupted);
            }
        }

        internal long Enqueue(ExtentLog log, Extent extent)
        {
            lock (_gate)
            {
                // The flush worker uses only the work item's handle and its own synchronization.
                while (!_stopping && !log.HasFailure && _pending == PendingLimit)
                    _ = Monitor.Wait(_gate);

                CheckOpen();
                log.CheckFailure();
                var ticket = checked(_issued + 1);
                _queue.Enqueue(new Work(log, extent, ticket));
                _issued = ticket;
                _pending++;
                Monitor.PulseAll(_gate);
                return ticket;
            }
        }

        internal byte[]? RentAvailableAppendMirror()
        {
            lock (_gate)
            {
                CheckOpen();
                if (_appendMirrorInUse)
                    return null;

                var buffer = _appendMirror ??= GC.AllocateUninitializedArray<byte>(ExtentBytes);
                _appendMirrorInUse = true;
                return buffer;
            }
        }

        /// <summary>Gets the mirror shared by the flush worker across generations.</summary>
        /// <returns>The buffer reserved for staging a flush.</returns>
        internal byte[] RentFlushMirror() => _flushMirror ??= GC.AllocateUninitializedArray<byte>(ExtentBytes);

        internal void ReturnAppendMirror()
        {
            lock (_gate)
                _appendMirrorInUse = false;
        }

        private void CheckOpen() => ObjectDisposedException.ThrowIf(_stopping, this);

        private void Run()
        {
            while (true)
            {
                Work work;
                lock (_gate)
                {
                    while (_queue.Count == 0 && !_stopping)
                        _ = Monitor.Wait(_gate);

                    if (!_queue.TryDequeue(out work))
                        return;
                }

                try
                {
                    if (!work.Log.HasFailure)
                        work.Extent.Flush();
                }
                catch (Exception error)
                {
                    work.Log.Fault(error);
                }
                finally
                {
                    lock (_gate)
                    {
                        _pending--;
                        _completed = work.Ticket;
                        Monitor.PulseAll(_gate);
                    }
                }
            }
        }

        private void Stop()
        {
            if (Thread.CurrentThread == _thread)
                throw new InvalidOperationException("An extent writer cannot dispose itself.");

            lock (_gate)
            {
                _stopping = true;
                Monitor.PulseAll(_gate);
            }
        }

        private readonly record struct Work(ExtentLog Log, Extent Extent, long Ticket);
    }
}

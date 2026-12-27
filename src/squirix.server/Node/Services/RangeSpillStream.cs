using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Seekable scratch space owned by one handoff or repair. The caller serializes access to the cursor.</summary>
internal sealed class RangeSpillStream : Stream
{
    private readonly SafeFileHandle _handle;
    private DirectoryInfo? _directory;
    private long _position;

    internal RangeSpillStream()
    {
        // OpenPrivate tightens Unix permissions after creation. Keep even the newly created file
        // inside a directory accessible only to its owner until the handle closes.
        _directory = OperatingSystem.IsWindows() ? null : Directory.CreateTempSubdirectory();
        try
        {
            Name = Path.Join(_directory?.FullName ?? Path.GetTempPath(), Path.GetRandomFileName());
            const FileOptions options = FileOptions.Asynchronous | FileOptions.DeleteOnClose | FileOptions.SequentialScan;
            _handle = FileEx.OpenPrivate(Name, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, options);
        }
        catch
        {
            _directory?.Delete();
            throw;
        }
    }

    public override bool CanRead => !_handle.IsClosed;

    public override bool CanSeek => !_handle.IsClosed;

    public override bool CanWrite => !_handle.IsClosed;

    public override long Length => RandomAccess.GetLength(_handle);

    public override long Position
    {
        get
        {
            ObjectDisposedException.ThrowIf(_handle.IsClosed, this);
            return _position;
        }

        set
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            ObjectDisposedException.ThrowIf(_handle.IsClosed, this);
            _position = value;
        }
    }

    internal string Name { get; }

    public override void Flush() => ObjectDisposedException.ThrowIf(_handle.IsClosed, this);

    public override Task FlushAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);

        ObjectDisposedException.ThrowIf(_handle.IsClosed, this);
        return Task.CompletedTask;
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        return Read(buffer.AsSpan(offset, count));
    }

    public override int Read(Span<byte> buffer)
    {
        var read = RandomAccess.Read(_handle, buffer, _position);
        _position += read;
        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var read = await RandomAccess.ReadAsync(_handle, buffer, _position, cancellationToken).ConfigureAwait(false);
        _position += read;
        return read;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        var start = origin switch
        {
            SeekOrigin.Begin => 0L,
            SeekOrigin.Current => Position,
            SeekOrigin.End => Length,
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        var next = checked(start + offset);
        if (next < 0)
            throw new IOException("Cannot seek before the beginning of a range spill.");

        Position = next;
        return next;
    }

    public override void SetLength(long value)
    {
        RandomAccess.SetLength(_handle, value);
        if (_position > value)
            _position = value;
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        Write(buffer.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        RandomAccess.Write(_handle, buffer, _position);
        _position += buffer.Length;
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        await RandomAccess.WriteAsync(_handle, buffer, _position, cancellationToken).ConfigureAwait(false);
        _position += buffer.Length;
    }

    protected override void Dispose(bool disposing)
    {
        try
        {
            if (disposing)
            {
                _handle.Dispose();
                Interlocked.Exchange(ref _directory, null)?.Delete();
            }
        }
        finally
        {
            base.Dispose(disposing);
        }
    }
}

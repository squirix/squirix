using System;
using System.Runtime.InteropServices;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeReceiptImport(int Receipt, Guid Attempt, Guid Source, HandoffLogPosition Activation);

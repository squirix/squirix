using System;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeReceiptImport(int Receipt, Guid Attempt, Guid Source, HandoffLogPosition Activation);

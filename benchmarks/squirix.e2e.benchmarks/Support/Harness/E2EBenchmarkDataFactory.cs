using System;
using System.Collections.Generic;
using System.Globalization;
using Squirix.E2EBenchmarks.Fixtures;
using Squirix.Server.TestKit;

namespace Squirix.E2EBenchmarks.Support.Harness;

/// <summary>Creates deterministic values for benchmark setup and write paths.</summary>
internal static class E2EBenchmarkDataFactory
{
    private static readonly DateTimeOffset BaseInstant = new(2026, 6, 6, 0, 0, 0, TimeSpan.Zero);

    internal static long CreateLong(int index) => index;

    internal static BenchmarkOrder CreateOrder(int index) => new(
        string.Create(CultureInfo.InvariantCulture, $"order-{index:D8}"),
        $"customer-{NodeInvariantIndexStrings.FormatD4(index % 128)}",
        BaseInstant.AddSeconds(index),
        [
            new BenchmarkOrderLine { Sku = "SKU-001", Quantity = 1 + (index % 5), Price = 9.95m },
            new BenchmarkOrderLine { Sku = "SKU-002", Quantity = 2, Price = 19.50m },
        ],
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["source"] = "benchmark",
            ["bucket"] = NodeInvariantIndexStrings.Format(index % 16),
        });

    internal static string CreateSmallString(int index) => string.Create(CultureInfo.InvariantCulture, $"value-{index:D8}");

    internal static BenchmarkUserProfile CreateUserProfile(int index) => new(
        index,
        string.Create(CultureInfo.InvariantCulture, $"User {index:D8}"),
        string.Create(CultureInfo.InvariantCulture, $"user{index:D8}@example.test"),
        new BenchmarkAddress("Seattle", "Pine Street", NodeInvariantIndexStrings.Format(98000 + (index % 100))),
        ["reader", "writer"],
        BaseInstant.AddMinutes(index),
        index % 17 == 0 ? BenchmarkUserStatus.Blocked : BenchmarkUserStatus.Active);
}

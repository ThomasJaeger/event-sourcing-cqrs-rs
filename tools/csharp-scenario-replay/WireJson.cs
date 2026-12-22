using System.Text.Encodings.Web;
using System.Text.Json;

// Compares what C# wrote for an event with what a scenario expects, as JSON values, and prints
// either side for the report.
internal static class WireJson
{
    // The store writes these from Money's amount and currency. A specification may leave them out,
    // so they are compared only where it writes them.
    private static readonly HashSet<string> OmittableMoneyMembers =
        new(StringComparer.Ordinal) { "decimal_places", "is_negative", "is_zero" };

    // Relaxed escaping keeps non-ASCII text readable in the report. Control characters such as NUL
    // are still escaped, so they stay visible.
    public static readonly JsonSerializerOptions DisplayOptions =
        new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static string Show(JsonElement value) => JsonSerializer.Serialize(value, DisplayOptions);

    public static string Quote(string text) => JsonSerializer.Serialize(text, DisplayOptions);

    // The first difference as a path and both values, or null when the two agree.
    public static string? Difference(JsonElement expected, JsonElement actual, string path)
    {
        if (expected.ValueKind != actual.ValueKind)
            return $"{path}: expected {Show(expected)}, C# wrote {Show(actual)}";
        return expected.ValueKind switch
        {
            JsonValueKind.Object => ObjectDifference(expected, actual, path),
            JsonValueKind.Array => ArrayDifference(expected, actual, path),
            JsonValueKind.Number when !NumbersEqual(expected, actual)
                => $"{path}: expected {expected.GetRawText()}, C# wrote {actual.GetRawText()}",
            JsonValueKind.String when expected.GetString() != actual.GetString()
                => $"{path}: expected {Show(expected)}, C# wrote {Show(actual)}",
            _ => null,
        };
    }

    private static string? ObjectDifference(JsonElement expected, JsonElement actual, string path)
    {
        foreach (var member in expected.EnumerateObject())
        {
            var difference = actual.TryGetProperty(member.Name, out var value)
                ? Difference(member.Value, value, $"{path}.{member.Name}")
                : $"{path}.{member.Name}: C# does not write it";
            if (difference is not null)
                return difference;
        }
        foreach (var member in actual.EnumerateObject())
        {
            if (!expected.TryGetProperty(member.Name, out _) && !OmittableMoneyMembers.Contains(member.Name))
                return $"{path}.{member.Name}: C# writes {Show(member.Value)}, the specification does not";
        }
        return null;
    }

    private static string? ArrayDifference(JsonElement expected, JsonElement actual, string path)
    {
        if (expected.GetArrayLength() != actual.GetArrayLength())
            return $"{path}: expected {expected.GetArrayLength()} elements, C# wrote {actual.GetArrayLength()}";
        var index = 0;
        foreach (var (left, right) in expected.EnumerateArray().Zip(actual.EnumerateArray()))
        {
            var difference = Difference(left, right, $"{path}[{index++}]");
            if (difference is not null)
                return difference;
        }
        return null;
    }

    // A decimal carries its scale onto the wire, so 12.5 and 12.50 are one amount stored two ways.
    // The scale counts: the specification's text is what every other implementation is held to.
    private static bool NumbersEqual(JsonElement expected, JsonElement actual)
        => expected.TryGetDecimal(out var left) && actual.TryGetDecimal(out var right)
            ? left == right && left.Scale == right.Scale
            : expected.GetRawText() == actual.GetRawText();
}

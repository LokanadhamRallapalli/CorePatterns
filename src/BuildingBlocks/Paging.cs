using System.Text;

namespace BuildingBlocks;

/// <summary>Opaque keyset cursor over (CreatedAt, Id). Stable under concurrent inserts, unlike OFFSET.</summary>
public static class Cursor
{
    public static string Encode(DateTimeOffset createdAt, Guid id) =>
        Convert.ToBase64String(Encoding.UTF8.GetBytes($"{createdAt.UtcTicks}|{id}"));

    public static bool TryDecode(string? cursor, out DateTimeOffset createdAt, out Guid id)
    {
        createdAt = default;
        id = default;
        if (string.IsNullOrWhiteSpace(cursor)) return false;
        try
        {
            var parts = Encoding.UTF8.GetString(Convert.FromBase64String(cursor)).Split('|');
            createdAt = new DateTimeOffset(long.Parse(parts[0]), TimeSpan.Zero);
            id = Guid.Parse(parts[1]);
            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }
}

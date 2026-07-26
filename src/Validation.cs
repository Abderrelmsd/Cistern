using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Cistern;

/// <summary>Checks shared by every backend, so the same request means the same thing (or fails the same way) everywhere.</summary>
public static class SearchValidation
{
    public const int MaxLimit = 1000;
    public const int MaxOffset = 100_000;
    public const int MaxDocumentBytes = 1_000_000;
    public const int MaxTextChars = 500_000;

    public static void Validate(SearchRequest r, CollectionDefinition c)
    {
        if (string.IsNullOrWhiteSpace(r.TenantId)) throw new InvalidQueryException("A tenant id is required.");
        if (r.Limit is < 1 or > MaxLimit) throw new InvalidQueryException($"Limit must be 1-{MaxLimit}.");
        if (r.Offset is < 0 or > MaxOffset) throw new InvalidQueryException($"Offset must be 0-{MaxOffset}.");
        if (r.Query is not null) ValidateNode(r.Query, c, 0);
        foreach (var f in r.Filters) ValidateFilter(f, c);
        foreach (var s in r.Sort)
        {
            if (s.Field == SortSpec.Score) continue;
            var d = c.Field(s.Field) ?? throw new InvalidQueryException($"Cannot sort by unknown field '{s.Field}'.");
            if (d.Type == FieldType.Text) throw new InvalidQueryException($"Cannot sort by text field '{s.Field}'; use a Keyword field.");
        }
    }

    public static void ValidateFilter(SearchFilter f, CollectionDefinition c)
    {
        var d = c.Field(f.Field) ?? throw new InvalidQueryException($"Cannot filter on unknown field '{f.Field}'.");
        if (d.Type == FieldType.Text) throw new InvalidQueryException($"Cannot filter on text field '{f.Field}'; use a Keyword field for exact matching.");
        var expected = f.Op switch { FilterOp.Exists => 0, FilterOp.In => -1, _ => 1 };
        if (expected == 0 && f.Values.Count != 0 || expected == 1 && f.Values.Count != 1 || expected == -1 && f.Values.Count == 0 || f.Values.Count > 1000)
            throw new InvalidQueryException($"Filter {f.Op} on '{f.Field}' has an invalid number of values ({f.Values.Count}).");
        if (f.Op is FilterOp.Gt or FilterOp.Gte or FilterOp.Lt or FilterOp.Lte && d.Type == FieldType.Boolean) throw new InvalidQueryException($"Range filters don't apply to boolean field '{f.Field}'.");
        foreach (var v in f.Values) if (Coerce(v, d.Type) is null) throw new InvalidQueryException($"Value '{v}' is not a valid {d.Type} for field '{f.Field}'.");
    }

    private static void ValidateNode(QueryNode n, CollectionDefinition c, int depth)
    {
        if (depth > 20) throw new InvalidQueryException("Query is nested too deeply.");
        switch (n)
        {
            case TermNode { Field: { } f }: RequireText(c, f); break;
            case PhraseNode { Field: { } f }: RequireText(c, f); break;
            case AndNode a: foreach (var x in a.Children) ValidateNode(x, c, depth + 1); break;
            case OrNode o: foreach (var x in o.Children) ValidateNode(x, c, depth + 1); break;
            case NotNode nn: ValidateNode(nn.Child, c, depth + 1); break;
        }
    }

    private static void RequireText(CollectionDefinition c, string field)
    {
        if (c.Field(field) is not { Type: FieldType.Text }) throw new InvalidQueryException($"'{field}' is not a text field of '{c.Name}'; only text fields can be searched.");
    }

    public static void ValidateDocument(IndexOperation op, CollectionDefinition c)
    {
        if (string.IsNullOrWhiteSpace(op.TenantId)) throw new InvalidDocumentException("A tenant id is required.");
        if (string.IsNullOrWhiteSpace(op.DocumentId) || op.DocumentId.Length > 200) throw new InvalidDocumentException("Document id is required (max 200 characters).");
        if (op.Kind != IndexOpKind.Upsert) return;
        if (op.Source is null) throw new InvalidDocumentException("An upsert needs a document body.");
        if (op.Source.ToJsonString().Length > MaxDocumentBytes) throw new InvalidDocumentException($"Document exceeds {MaxDocumentBytes} characters.");
        foreach (var f in c.Fields)
        {
            if (!op.Source.TryGetPropertyValue(f.Name, out var v) || v is null) continue;
            if (f.Type != FieldType.Text && f.Type != FieldType.Keyword && v is JsonArray) throw new InvalidDocumentException($"Field '{f.Name}' ({f.Type}) can't be an array.");
            if (f.Type == FieldType.Text ? !IsStringLike(v) : f.Type == FieldType.Keyword ? !IsStringOrStringArray(v) : !StrictlyTyped(v, f.Type))
                throw new InvalidDocumentException($"Field '{f.Name}' is not a valid {f.Type} value.");
        }
    }

    /// <summary>Stored numbers must be JSON numbers, booleans JSON booleans, dates ISO strings — so every backend can rely on the raw JSON types.</summary>
    private static bool StrictlyTyped(JsonNode v, FieldType type) => v is JsonValue jv && type switch
    {
        FieldType.Number => jv.GetValueKind() == JsonValueKind.Number,
        FieldType.Boolean => jv.GetValueKind() is JsonValueKind.True or JsonValueKind.False,
        FieldType.Date => jv.GetValueKind() == JsonValueKind.String && Coerce(v, FieldType.Date) is not null,
        _ => false,
    };

    private static bool IsStringOrStringArray(JsonNode v) => v is JsonValue { } jv && jv.GetValueKind() == JsonValueKind.String
        || v is JsonArray arr && arr.All(x => x is JsonValue xv && xv.GetValueKind() == JsonValueKind.String);

    private static bool IsStringLike(JsonNode v) => v is JsonValue jv && jv.GetValueKind() is JsonValueKind.String or JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False
        || v is JsonArray arr && arr.All(x => x is JsonValue);

    /// <summary>Normalises a filter/document value to its comparable form for the field type; null when it can't be.</summary>
    public static object? Coerce(JsonNode? v, FieldType type)
    {
        if (v is not JsonValue jv) return null;
        switch (type)
        {
            case FieldType.Keyword: return jv.GetValueKind() == JsonValueKind.String ? jv.GetValue<string>() : null;
            case FieldType.Number:
                if (jv.GetValueKind() == JsonValueKind.Number) return double.Parse(jv.ToJsonString(), CultureInfo.InvariantCulture);
                return jv.GetValueKind() == JsonValueKind.String && double.TryParse(jv.GetValue<string>(), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : null;
            case FieldType.Date:
                return jv.GetValueKind() == JsonValueKind.String && DateTimeOffset.TryParse(jv.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var dt) ? dt.ToUniversalTime() : null;
            case FieldType.Boolean:
                return jv.GetValueKind() switch { JsonValueKind.True => true, JsonValueKind.False => false, JsonValueKind.String when bool.TryParse(jv.GetValue<string>(), out var b) => b, _ => null };
            default: return null;
        }
    }
}

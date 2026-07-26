using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Cistern;

public enum FieldType
{
    /// <summary>Full-text searchable (stemmed/analysed per the collection's language). Not filterable — use a Keyword field for exact matches.</summary>
    Text,
    /// <summary>Exact string (or array of strings): filter, sort and facet.</summary>
    Keyword,
    Number,
    /// <summary>ISO-8601 timestamp strings.</summary>
    Date,
    Boolean,
}

/// <summary>Relevance weight of a text field, like Postgres' A–D: matches in higher-weighted fields rank higher.</summary>
public enum TextWeight { A, B, C, D }

public sealed record FieldDefinition(string Name, FieldType Type)
{
    public TextWeight Weight { get; init; } = TextWeight.D;
}

/// <summary>
/// The shape of a collection: which JSON fields of a document are indexed and how. Fields not listed are stored (and returned with hits) but not searchable.
/// <see cref="Language"/> is the text-search configuration (<c>simple</c>, <c>english</c>, <c>french</c>…; letters/underscores only).
/// </summary>
public sealed record CollectionDefinition(string Name, IReadOnlyList<FieldDefinition> Fields)
{
    public string Language { get; init; } = "simple";

    private static readonly Regex NameRx = new(@"^[a-z][a-z0-9_\-\.]{0,62}$", RegexOptions.Compiled);
    private static readonly Regex FieldRx = new(@"^[A-Za-z_][A-Za-z0-9_]{0,62}$", RegexOptions.Compiled);
    private static readonly Regex LangRx = new(@"^[a-z_]{1,30}$", RegexOptions.Compiled);

    public FieldDefinition? Field(string name) => Fields.FirstOrDefault(f => f.Name == name);
    public IEnumerable<FieldDefinition> TextFields => Fields.Where(f => f.Type == FieldType.Text);

    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>();
        if (!NameRx.IsMatch(Name ?? "")) errors.Add($"Collection name '{Name}' must be lowercase letters, digits, '_', '-' or '.' (max 63, starting with a letter).");
        if (!LangRx.IsMatch(Language ?? "")) errors.Add($"Language '{Language}' must be a text-search configuration name (lowercase letters and '_').");
        foreach (var f in Fields ?? [])
            if (!FieldRx.IsMatch(f.Name ?? "")) errors.Add($"Field name '{f.Name}' must be letters, digits or '_' (max 63).");
        foreach (var d in (Fields ?? []).GroupBy(f => f.Name).Where(g => g.Count() > 1)) errors.Add($"Field '{d.Key}' is defined more than once.");
        return errors;
    }
}

/// <summary>A document to index. <see cref="Fields"/> is the full JSON body (kept as the stored source).</summary>
public sealed record IndexDocument(string Id, JsonObject Fields);

public enum IndexOpKind { Upsert, Delete }

public sealed record IndexOperation(IndexOpKind Kind, string TenantId, string Collection, string DocumentId, JsonObject? Source = null)
{
    public static IndexOperation Upsert(string tenantId, string collection, IndexDocument d) => new(IndexOpKind.Upsert, tenantId, collection, d.Id, d.Fields);
    public static IndexOperation Delete(string tenantId, string collection, string id) => new(IndexOpKind.Delete, tenantId, collection, id);
}

public class CisternException(string message, Exception? inner = null) : Exception(message, inner);
public sealed class UnknownCollectionException(string name) : CisternException($"Collection '{name}' is not registered.");
public sealed class InvalidDocumentException(string message) : CisternException(message);
/// <summary>The query or its filters are not valid for the collection (unknown field, wrong field type…).</summary>
public sealed class InvalidQueryException(string message) : CisternException(message);

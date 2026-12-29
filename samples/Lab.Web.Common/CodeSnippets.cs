using System.Reflection;

namespace Lab.Messaging.Web;

public sealed record Snippet(string Id, string Title, string File, string Code);

/// <summary>Lê, dos ficheiros compilados, os blocos marcados com "#region aula:id Título".</summary>
public static class CodeSnippets
{
    public static IReadOnlyList<Snippet> All()
    {
        var assembly = Assembly.GetEntryAssembly()!;
        var result = new List<Snippet>();
        foreach (var name in assembly.GetManifestResourceNames().Where(n => n.StartsWith("aula/", StringComparison.Ordinal)))
        {
            using var reader = new StreamReader(assembly.GetManifestResourceStream(name)!);
            string? id = null, title = null;
            var lines = new List<string>();
            while (reader.ReadLine() is { } line)
            {
                var text = line.TrimStart();
                if (text.StartsWith("#region aula:", StringComparison.Ordinal))
                {
                    var parts = text["#region aula:".Length..].Split(' ', 2);
                    (id, title) = (parts[0], parts[1]);
                    lines.Clear();
                }
                else if (id is not null && text.StartsWith("#endregion", StringComparison.Ordinal))
                {
                    var indent = lines.Where(l => l.Trim().Length > 0).Min(l => l.Length - l.TrimStart().Length);
                    result.Add(new(id, title!, name["aula/".Length..],
                        string.Join('\n', lines.Select(l => l.Length >= indent ? l[indent..] : l))));
                    id = null;
                }
                else if (id is not null)
                {
                    lines.Add(line);
                }
            }
        }

        return result;
    }
}

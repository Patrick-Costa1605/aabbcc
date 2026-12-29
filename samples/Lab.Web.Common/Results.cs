using System.Text.Json;

namespace Lab.Messaging.Web;

/// <summary>Um número medido. Key é igual nas duas plataformas, para a dashboard os pôr lado a lado.</summary>
public sealed record Metric(string Key, string Label, double Value, string Unit, string Explain);

public sealed record ScenarioResult(string Id, string Title, string Headline, bool Good, Metric[] Metrics,
    string Conditions, DateTimeOffset When);

/// <summary>
/// Guarda o último resultado de cada cenário numa pasta comum às duas aplicações,
/// para a dashboard de qualquer uma mostrar Kafka e Pulsar lado a lado.
/// </summary>
public static class ResultStore
{
    private static readonly string Folder = Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData, Environment.SpecialFolderOption.Create),
        "LabMensagens");

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { WriteIndented = true };
    private static readonly Lock Gate = new();

    private static string File(string platform) => Path.Combine(Folder, $"resultados2-{platform.ToLowerInvariant()}.json");

    public static Dictionary<string, ScenarioResult> Load(string platform)
    {
        lock (Gate)
        {
            try
            {
                return JsonSerializer.Deserialize<Dictionary<string, ScenarioResult>>(System.IO.File.ReadAllText(File(platform)), Json) ?? [];
            }
            catch (Exception ex) when (ex is IOException or JsonException)
            {
                return [];
            }
        }
    }

    public static void Save(string platform, ScenarioResult result)
    {
        var all = Load(platform);
        all[result.Id] = result;
        lock (Gate)
        {
            Directory.CreateDirectory(Folder);
            System.IO.File.WriteAllText(File(platform), JsonSerializer.Serialize(all, Json));
        }
    }
}

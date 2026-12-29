using System.Text.Json;

namespace Lab.Messaging.Web;

/// <summary>Um valor medido. A chave é igual nas duas plataformas, para se poderem comparar.</summary>
public sealed record Measure(double Value, double? Min, double? Max, string Env, string Conditions, DateTimeOffset When);

/// <summary>Últimos valores de cada plataforma, numa pasta comum às duas aplicações.</summary>
public static class ResultStore
{
    private static readonly string Folder = Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData, Environment.SpecialFolderOption.Create),
        "LabMensagens");

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { WriteIndented = true };
    private static readonly Lock Gate = new();

    private static string PathOf(string platform) => Path.Combine(Folder, $"comparacao-{platform.ToLowerInvariant()}.json");

    public static Dictionary<string, Measure> Load(string platform)
    {
        lock (Gate)
        {
            try { return JsonSerializer.Deserialize<Dictionary<string, Measure>>(File.ReadAllText(PathOf(platform)), Json) ?? []; }
            catch (Exception ex) when (ex is IOException or JsonException) { return []; }
        }
    }

    public static void Save(string platform, string key, Measure measure)
    {
        lock (Gate)
        {
            var all = Load(platform);
            all[key] = measure;
            Directory.CreateDirectory(Folder);
            File.WriteAllText(PathOf(platform), JsonSerializer.Serialize(all, Json));
        }
    }
}

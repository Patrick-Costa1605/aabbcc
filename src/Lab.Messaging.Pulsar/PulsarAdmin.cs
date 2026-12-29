using System.Net;
using System.Net.Http.Json;

namespace Lab.Messaging.Pulsar;

/// <summary>Preparação dos ambientes pela API de administração do Pulsar (porta 8080).</summary>
public static class PulsarAdmin
{
    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(10) };

    /// <summary>
    /// Cria o namespace (com retenção de 60 min / 100 MB, para um grupo novo poder ler pedidos anteriores)
    /// e os topics que faltam. Devolve os nomes dos topics criados.
    /// </summary>
    public static async Task<IReadOnlyList<string>> EnsureAsync(string adminUrl, string ns, IEnumerable<string> topics)
    {
        var root = adminUrl.TrimEnd('/') + "/admin/v2";
        using (var response = await Http.PutAsync($"{root}/namespaces/{ns}", null))
        {
            if (response.StatusCode != HttpStatusCode.Conflict)
            {
                response.EnsureSuccessStatusCode();
            }
        }

        using (var response = await Http.PostAsJsonAsync($"{root}/namespaces/{ns}/retention",
            new { retentionTimeInMinutes = 60, retentionSizeInMB = 100 }))
        {
            response.EnsureSuccessStatusCode();
        }

        var existing = await ListAsync(adminUrl, ns);
        var created = new List<string>();
        foreach (var topic in topics.Where(t => !existing.Contains(t)))
        {
            using var response = await Http.PutAsync($"{root}/persistent/{ns}/{topic}", null);
            if (response.StatusCode == HttpStatusCode.Conflict) continue;
            response.EnsureSuccessStatusCode();
            created.Add(topic);
        }

        // Sem uma subscrição, o Pulsar apagaria as mensagens da fila de erros (e o próprio topic) com o tempo.
        foreach (var topic in topics.Where(t => t.EndsWith(Delivery.DeadLetterSuffix, StringComparison.Ordinal)))
        {
            using var response = await Http.PutAsync($"{root}/persistent/{ns}/{topic}/subscription/fila-de-erros", null);
            if (response.StatusCode != HttpStatusCode.Conflict)
            {
                response.EnsureSuccessStatusCode();
            }
        }

        return created;
    }

    /// <summary>Apaga uma subscrição e o que ela ainda tinha por ler. Não existir não é erro.</summary>
    public static async Task DeleteSubscriptionAsync(string adminUrl, string ns, string topic, string subscription)
    {
        using var response = await Http.DeleteAsync(
            $"{adminUrl.TrimEnd('/')}/admin/v2/persistent/{ns}/{topic}/subscription/{subscription}?force=true");
        if (response.StatusCode != HttpStatusCode.NotFound)
        {
            response.EnsureSuccessStatusCode();
        }
    }

    /// <summary>Cria uma subscrição que começa na próxima mensagem.</summary>
    public static async Task CreateSubscriptionAsync(string adminUrl, string ns, string topic, string subscription)
    {
        using var response = await Http.PutAsync($"{adminUrl.TrimEnd('/')}/admin/v2/persistent/{ns}/{topic}/subscription/{subscription}", null);
        if (response.StatusCode != HttpStatusCode.Conflict) response.EnsureSuccessStatusCode();
    }

    /// <summary>Apaga um topic e as suas subscrições. Não existir não é erro.</summary>
    public static async Task DeleteTopicAsync(string adminUrl, string ns, string topic)
    {
        using var response = await Http.DeleteAsync($"{adminUrl.TrimEnd('/')}/admin/v2/persistent/{ns}/{topic}?force=true");
        if (response.StatusCode != HttpStatusCode.NotFound) response.EnsureSuccessStatusCode();
    }

    /// <summary>Nomes dos topics persistentes do namespace (vazio se o namespace não existir).</summary>
    public static async Task<IReadOnlySet<string>> ListAsync(string adminUrl, string ns)
    {
        using var response = await Http.GetAsync($"{adminUrl.TrimEnd('/')}/admin/v2/persistent/{ns}");
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return new HashSet<string>();
        }

        response.EnsureSuccessStatusCode();
        var names = await response.Content.ReadFromJsonAsync<string[]>() ?? [];
        return names.Select(n => n[(n.LastIndexOf('/') + 1)..]).ToHashSet(StringComparer.Ordinal);
    }
}

using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Lab.Messaging.Kafka;

/// <summary>Criação explícita de topics (no ambiente de produção a criação automática está desligada).</summary>
public static class KafkaTopics
{
    /// <summary>Cria os topics que faltam. Devolve os nomes dos que foram criados.</summary>
    public static async Task<IReadOnlyList<string>> EnsureAsync(string bootstrapServers, IEnumerable<(string Name, int Partitions)> topics)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();

        var existing = admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics
            .Where(t => !t.Error.IsError)
            .Select(t => t.Topic)
            .ToHashSet(StringComparer.Ordinal);

        var missing = topics.Where(t => !existing.Contains(t.Name)).ToList();
        if (missing.Count == 0)
        {
            return [];
        }

        try
        {
            await admin.CreateTopicsAsync(missing.Select(t => new TopicSpecification
            {
                Name = t.Name,
                NumPartitions = t.Partitions,
                ReplicationFactor = 1,
            }));
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => !r.Error.IsError || r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // Outro processo criou-os entretanto.
        }

        return missing.Select(t => t.Name).ToList();
    }

    /// <summary>Número de partições de cada topic indicado (0 se não existir).</summary>
    public static IReadOnlyDictionary<string, int> Describe(string bootstrapServers, IEnumerable<string> names)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();
        var topics = admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics
            .Where(t => !t.Error.IsError)
            .ToDictionary(t => t.Topic, t => t.Partitions.Count, StringComparer.Ordinal);
        return names.ToDictionary(n => n, n => topics.TryGetValue(n, out var count) ? count : 0, StringComparer.Ordinal);
    }
}

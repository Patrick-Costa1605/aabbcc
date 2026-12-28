using Lab.Messaging.Kafka;
using Lab.Messaging.Pulsar;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>O que o laboratório precisa de uma instância, igual para as duas plataformas.</summary>
public sealed record BusSpec(string Name)
{
    public bool PeriodicAck { get; init; }
    public Action<string>? Log { get; init; }
    public Action<string, Envelope, string>? DeadLettered { get; init; }
    public Action<IReadOnlyList<int>>? Assigned { get; init; }
    public Action<IReadOnlyList<int>>? Revoked { get; init; }
}

/// <summary>Único sítio, na consola e na interface, que sabe que plataforma está por baixo.</summary>
public interface ILabBroker
{
    string Name { get; }
    IReadOnlyList<string> Environments { get; }

    /// <summary>Kafka reparte partições pelas instâncias; a subscrição Key_Shared do Pulsar reparte chaves.</summary>
    bool HasPartitions { get; }

    string Address(string env);
    ILabBus CreateBus(string env, BusSpec spec);
    Task<IReadOnlyList<string>> EnsureAsync(string env, IReadOnlyList<string> topics);

    /// <summary>Por topic: número de partições (Kafka) ou 1 (Pulsar); 0 se não existir.</summary>
    Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics);
}

public static class LabBrokers
{
    public static ILabBroker Create(IConfiguration config)
    {
        var name = config["Lab:Broker"] ?? "Kafka";
        return name.Equals("Pulsar", StringComparison.OrdinalIgnoreCase) ? new PulsarLab(config)
            : name.Equals("Kafka", StringComparison.OrdinalIgnoreCase) ? new KafkaLab(config)
            : throw new InvalidOperationException($"Lab:Broker desconhecido: '{name}'. Use Kafka ou Pulsar.");
    }

    public static IReadOnlyList<string> Topics(string stateSubject, string recipeSubject, string? inbox)
    {
        List<string> topics = [stateSubject, recipeSubject,
            stateSubject + Delivery.DeadLetterSuffix, recipeSubject + Delivery.DeadLetterSuffix];
        if (inbox is not null) topics.Add(inbox);
        return topics;
    }
}

internal sealed class KafkaLab(IConfiguration config) : ILabBroker
{
    private readonly string _inbox = config["Lab:InboxTopic"] ?? "lab.inbox";
    private readonly int _partitions = int.TryParse(config["Lab:Partitions"], out var p) ? p : 3;

    public string Name => "Kafka";
    public bool HasPartitions => true;

    public IReadOnlyList<string> Environments { get; } = config.GetSection("Environments").GetChildren()
        .Where(c => c["BootstrapServers"] is not null).Select(c => c.Key).ToList();

    public string Address(string env) => config[$"Environments:{env}:BootstrapServers"]!;

    public ILabBus CreateBus(string env, BusSpec spec) => new KafkaMessageBus(new KafkaBusOptions
    {
        BootstrapServers = Address(env),
        InboxTopic = _inbox,
        InstanceName = spec.Name,
        CommitMode = spec.PeriodicAck ? CommitMode.Periodic : CommitMode.PerMessage,
        AutoCommitIntervalMs = 5000,
        DeadLettered = spec.DeadLettered,
        Log = message =>
        {
            // As atribuições de partições já são registadas pelos dois avisos abaixo.
            if (!message.Contains("partições atribuídas", StringComparison.Ordinal)
                && !message.Contains("partições retiradas", StringComparison.Ordinal))
            {
                spec.Log?.Invoke(message);
            }
        },
        PartitionsAssigned = (_, list) => spec.Assigned?.Invoke(list),
        PartitionsRevoked = (_, list) => spec.Revoked?.Invoke(list),
    });

    public Task<IReadOnlyList<string>> EnsureAsync(string env, IReadOnlyList<string> topics)
        => KafkaTopics.EnsureAsync(Address(env), topics.Select(t => (t, _partitions)));

    public Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics)
        => Task.Run(() => new Dictionary<string, int>(KafkaTopics.Describe(Address(env), topics)));
}

internal sealed class PulsarLab(IConfiguration config) : ILabBroker
{
    public string Name => "Pulsar";
    public bool HasPartitions => false;

    public IReadOnlyList<string> Environments { get; } = config.GetSection("PulsarEnvironments").GetChildren()
        .Select(c => c.Key).ToList();

    private string Value(string env, string key) => config[$"PulsarEnvironments:{env}:{key}"]
        ?? throw new InvalidOperationException($"Falta PulsarEnvironments:{env}:{key} no appsettings.json");

    public string Address(string env) => $"{Value(env, "ServiceUrl")} ({Value(env, "Namespace")})";

    public ILabBus CreateBus(string env, BusSpec spec) => new PulsarMessageBus(new PulsarBusOptions
    {
        ServiceUrl = Value(env, "ServiceUrl"),
        Namespace = Value(env, "Namespace"),
        InstanceName = spec.Name,
        PeriodicAck = spec.PeriodicAck,
        DeadLettered = spec.DeadLettered,
        Log = spec.Log,
    });

    // O topic de respostas do Pulsar é criado por cada instância; não precisa de preparação.
    public Task<IReadOnlyList<string>> EnsureAsync(string env, IReadOnlyList<string> topics)
        => PulsarAdmin.EnsureAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topics);

    public async Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics)
    {
        var existing = await PulsarAdmin.ListAsync(Value(env, "AdminUrl"), Value(env, "Namespace"));
        return topics.ToDictionary(t => t, t => existing.Contains(t) ? 1 : 0, StringComparer.Ordinal);
    }
}

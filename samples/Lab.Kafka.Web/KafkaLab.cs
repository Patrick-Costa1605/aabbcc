using Lab.Messaging.Kafka;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

public sealed class KafkaLab(IConfiguration config) : ILabBroker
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
        RetryDelayMs = spec.RetryDelayMs,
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

    // No Kafka um grupo novo começa no fim do topic; os grupos vazios expiram sozinhos.
    public Task<string> FreshGroupAsync(string env, string topic, string group)
        => Task.FromResult($"{group}-{Guid.NewGuid().ToString("N")[..6]}");

    public Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics)
        => Task.Run(() => new Dictionary<string, int>(KafkaTopics.Describe(Address(env), topics)));
}

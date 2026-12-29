using Lab.Messaging.Pulsar;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

public sealed class PulsarLab(IConfiguration config) : ILabBroker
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
        RetryDelayMs = spec.RetryDelayMs,
        DeadLettered = spec.DeadLettered,
        Log = spec.Log,
    });

    // O topic de respostas do Pulsar é criado por cada instância; não precisa de preparação.
    public Task<IReadOnlyList<string>> EnsureAsync(string env, IReadOnlyList<string> topics)
        => PulsarAdmin.EnsureAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topics);

    // No Pulsar apaga-se a subscrição (criar sempre novas deixava mensagens guardadas para sempre).
    public async Task<string> FreshGroupAsync(string env, string topic, string group)
    {
        await PulsarAdmin.DeleteSubscriptionAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topic, group);
        return group;
    }

    public async Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics)
    {
        var existing = await PulsarAdmin.ListAsync(Value(env, "AdminUrl"), Value(env, "Namespace"));
        return topics.ToDictionary(t => t, t => existing.Contains(t) ? 1 : 0, StringComparer.Ordinal);
    }
}

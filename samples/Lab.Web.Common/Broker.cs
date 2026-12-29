namespace Lab.Messaging.Web;

/// <summary>O que o laboratório precisa de uma instância, igual para as duas plataformas.</summary>
public sealed record BusSpec(string Name)
{
    public bool PeriodicAck { get; init; }
    public int RetryDelayMs { get; init; } = 500;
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

    /// <summary>
    /// Nome de um grupo sem nada por ler, para um cenário não receber o que outro publicou antes.
    /// </summary>
    Task<string> FreshGroupAsync(string env, string topic, string group);

    /// <summary>Por topic: número de partições (Kafka) ou 1 (Pulsar); 0 se não existir.</summary>
    Task<Dictionary<string, int>> DescribeAsync(string env, IReadOnlyList<string> topics);
}

public static class LabTopics
{
    public static IReadOnlyList<string> Topics(string stateSubject, string recipeSubject, string? inbox)
    {
        List<string> topics = [stateSubject, recipeSubject,
            stateSubject + Delivery.DeadLetterSuffix, recipeSubject + Delivery.DeadLetterSuffix];
        if (inbox is not null) topics.Add(inbox);
        return topics;
    }
}

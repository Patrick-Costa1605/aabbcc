namespace Lab.Messaging.Pulsar;

public sealed class PulsarBusOptions
{
    public string ServiceUrl { get; set; } = "pulsar://localhost:6650";

    /// <summary>Namespace (tenant/nome) que separa os ambientes, por exemplo public/teste.</summary>
    public string Namespace { get; set; } = "public/teste";

    public string InstanceName { get; set; } = Environment.MachineName;

    /// <summary>Para subscrições novas: false = só mensagens a partir de agora; true = desde o início retido.</summary>
    public bool StartFromEarliest { get; set; }

    /// <summary>
    /// false = confirma cada mensagem (o habitual em Pulsar). true = junta as confirmações e envia-as
    /// a cada AckIntervalMs, para comparar com a confirmação automática do Kafka. É uma emulação feita aqui.
    /// </summary>
    public bool PeriodicAck { get; set; }

    public int AckIntervalMs { get; set; } = 5000;

    public int MaxAttempts { get; set; } = 3;

    public int RetryDelayMs { get; set; } = 500;

    public Action<string>? Log { get; set; }

    public Action<string, Envelope, string>? DeadLettered { get; set; }

    public string Topic(string subject) => $"persistent://{Namespace}/{subject}";
}

using System.Threading.Channels;

namespace Lab.Messaging.Web;

public sealed record LabMode(string Id, string Name, string Summary, bool AllowsDelay = false);

/// <summary>O que um consumidor do laboratório precisa para arrancar.</summary>
public sealed record ConsumerSettings(string Env, string Name, string Topic, string Group, string Mode, bool CommitEach, int WorkMs);

/// <summary>Envia mensagens e diz a que partição foram (-1 no Pulsar).</summary>
public interface ILabSender : IAsyncDisposable
{
    Task<int> SendAsync(string key, string body, int delaySeconds = 0);
}

/// <summary>A parte do laboratório escrita diretamente com a biblioteca de cada plataforma.</summary>
public interface ILabPlatform
{
    IReadOnlyList<LabMode> Modes { get; }
    Task EnsureAsync(string env, IReadOnlyList<string> topics);
    ILabSender CreateSender(string env, string topic);

    /// <summary>
    /// Cria um grupo (Kafka) ou subscrição (Pulsar) sem restos de outras sessões e devolve o nome real.
    /// Com fromNow, recebe tudo o que for enviado a partir deste momento, mesmo antes de haver quem leia.
    /// </summary>
    Task<string> CreateGroupAsync(string env, string topic, string name, bool fromNow);

    /// <summary>Apaga topics criados para uma medição, com tudo o que têm dentro.</summary>
    Task DeleteTopicsAsync(string env, IReadOnlyList<string> topics);

    /// <summary>Corre um consumidor (num processo à parte) até ser cancelado.</summary>
    Task ConsumeAsync(ConsumerSettings settings, Action<WorkerLine> emit, ChannelReader<string> commands, CancellationToken ct);
}

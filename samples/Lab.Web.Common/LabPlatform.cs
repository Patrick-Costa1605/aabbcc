using System.Threading.Channels;

namespace Lab.Messaging.Web;

public sealed record LabMode(string Id, string Name, string Summary, bool AllowsDelay = false);

/// <summary>O que um consumidor do laboratório precisa para arrancar.</summary>
public sealed record ConsumerSettings(string Env, string Name, string Topic, string Group, string Mode, int WorkMs);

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

    /// <summary>Corre um consumidor (num processo à parte) até ser cancelado.</summary>
    Task ConsumeAsync(ConsumerSettings settings, Action<WorkerLine> emit, ChannelReader<string> commands, CancellationToken ct);
}

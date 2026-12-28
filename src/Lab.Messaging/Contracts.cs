namespace Lab.Messaging;

/// <summary>
/// Interface comum de mensagens. As aplicações só conhecem esta interface;
/// a plataforma por baixo (Kafka, ou outra) pode ser trocada sem as alterar.
/// </summary>
public interface IMessageBus : IAsyncDisposable
{
    /// <summary>Publica uma mensagem. Cada grupo subscrito recebe uma cópia.</summary>
    Task PublishAsync(string subject, string body, string? key = null, CancellationToken ct = default);

    /// <summary>
    /// Subscreve um assunto. Instâncias com o mesmo grupo repartem as mensagens;
    /// grupos diferentes recebem cada um a sua cópia.
    /// </summary>
    ISubscription Subscribe(string subject, string group, Func<Envelope, CancellationToken, Task> handler);

    /// <summary>
    /// Envia um pedido e espera a resposta. Se quem responde falhar, devolve uma resposta de erro.
    /// Se não houver resposta dentro do tempo limite, lança <see cref="RequestTimeoutException"/>.
    /// </summary>
    Task<Reply> RequestAsync(string subject, string body, TimeSpan timeout, string? key = null, CancellationToken ct = default);

    /// <summary>
    /// Responde a pedidos de um assunto. Instâncias com o mesmo grupo repartem os pedidos.
    /// Uma exceção no handler é devolvida a quem pediu como resposta de erro.
    /// </summary>
    ISubscription Respond(string subject, string group, Func<Envelope, CancellationToken, Task<Reply>> handler);
}

/// <summary>Só para laboratório: acrescenta a simulação de falha súbita.</summary>
public interface ILabBus : IMessageBus
{
    /// <summary>Pára sem confirmar nem sair de forma ordenada, como um processo que morre.</summary>
    Task AbandonAsync();
}

/// <summary>
/// Regra comum às plataformas quando o processamento falha: tentar algumas vezes e, se continuar
/// a falhar, guardar a mensagem na fila de erros (assunto + ".dlq"). Só depois é confirmada.
/// </summary>
public static class Delivery
{
    public const string DeadLetterSuffix = ".dlq";

    /// <summary>Devolve null se correu bem, ou a última exceção se esgotou as tentativas.</summary>
    public static async Task<Exception?> TryAsync(Func<Task> process, int maxAttempts, TimeSpan delay,
        Action<int, Exception> onFailure, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await process();
                return null;
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                onFailure(attempt, ex);
                if (attempt >= maxAttempts)
                {
                    return ex;
                }
            }

            await Task.Delay(delay, ct);
        }
    }
}

/// <summary>Subscrição ativa. Ao fazer Dispose, sai do grupo de forma ordenada.</summary>
public interface ISubscription : IAsyncDisposable
{
    string Subject { get; }
    string Group { get; }
}

/// <summary>Mensagem recebida.</summary>
/// <param name="Source">Origem dentro da plataforma (por exemplo partição e offset), só para diagnóstico.</param>
public sealed record Envelope(
    string Subject,
    string? Key,
    string Body,
    IReadOnlyDictionary<string, string> Headers,
    DateTimeOffset Timestamp,
    string? Source = null)
{
    public string? Header(string name) => Headers.TryGetValue(name, out var value) ? value : null;
}

public enum ReplyStatus
{
    Ok,
    Error,
}

/// <summary>Resposta a um pedido.</summary>
public sealed record Reply(ReplyStatus Status, string Body)
{
    public bool IsOk => Status == ReplyStatus.Ok;

    public static Reply Ok(string body) => new(ReplyStatus.Ok, body);

    public static Reply Error(string message) => new(ReplyStatus.Error, message);
}

/// <summary>Não houve resposta dentro do tempo limite.</summary>
public sealed class RequestTimeoutException(string subject, TimeSpan timeout)
    : TimeoutException($"Sem resposta de '{subject}' em {timeout.TotalMilliseconds:0} ms");

/// <summary>Nomes dos cabeçalhos usados por todas as implementações.</summary>
public static class MessageHeaders
{
    public const string MessageId = "msg-id";
    public const string Sender = "sender";
    public const string ReplyTo = "reply-to";
    public const string CorrelationId = "correlation-id";
    public const string Status = "status";
    public const string ExpiresAt = "expires-at";
    public const string DeadLetterError = "dlq-error";
    public const string DeadLetterGroup = "dlq-group";
}

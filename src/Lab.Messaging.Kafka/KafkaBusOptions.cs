namespace Lab.Messaging.Kafka;

public sealed class KafkaBusOptions
{
    /// <summary>Endereço do Kafka (teste: localhost:9092, produção: localhost:9094).</summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>Topic onde chegam as respostas aos pedidos. Tem de existir.</summary>
    public string InboxTopic { get; set; } = "lab.inbox";

    /// <summary>Nome desta instância, para logs e cabeçalho "sender".</summary>
    public string InstanceName { get; set; } = Environment.MachineName;

    /// <summary>
    /// Para grupos novos: false = só mensagens a partir de agora (como no TIBCO RV);
    /// true = desde o início do histórico.
    /// </summary>
    public bool StartFromEarliest { get; set; }

    /// <summary>
    /// Como esta instância confirma (commit) o que já tratou. Ver <see cref="Lab.Messaging.Kafka.CommitMode"/>.
    /// </summary>
    public CommitMode CommitMode { get; set; } = CommitMode.PerMessage;

    /// <summary>Intervalo da confirmação automática (modo Periodic). Padrão do Kafka: 5000 ms.</summary>
    public int AutoCommitIntervalMs { get; set; } = 5000;

    /// <summary>Tempo até o grupo dar uma instância como perdida.</summary>
    public int SessionTimeoutMs { get; set; } = 10000;

    /// <summary>Tempo máximo para entregar uma mensagem ao Kafka antes de dar erro.</summary>
    public int MessageTimeoutMs { get; set; } = 10000;

    /// <summary>Tentativas de processamento antes de a mensagem ir para a fila de erros.</summary>
    public int MaxAttempts { get; set; } = 3;

    /// <summary>Espera entre tentativas. Enquanto dura, a partição fica parada (mantém a ordem).</summary>
    public int RetryDelayMs { get; set; } = 500;

    /// <summary>Chamado quando uma mensagem é guardada na fila de erros (grupo, mensagem, erro).</summary>
    public Action<string, Envelope, string>? DeadLettered { get; set; }

    /// <summary>Destino dos logs internos (atribuições de partições, erros). Opcional.</summary>
    public Action<string>? Log { get; set; }

    /// <summary>Chamado quando o grupo atribui partições a esta instância (grupo, partições).</summary>
    public Action<string, IReadOnlyList<int>>? PartitionsAssigned { get; set; }

    /// <summary>Chamado quando o grupo retira partições a esta instância (grupo, partições).</summary>
    public Action<string, IReadOnlyList<int>>? PartitionsRevoked { get; set; }
}

/// <summary>
/// Quando o consumer confirma ao Kafka o que já tratou. Em ambos os casos a garantia é
/// "pelo menos uma vez": o que foi tratado mas ainda não confirmado volta a ser entregue
/// se a instância morrer. Muda apenas o tamanho dessa janela.
/// </summary>
public enum CommitMode
{
    /// <summary>Commit síncrono depois de cada mensagem: janela mínima, mais pedidos ao broker.</summary>
    PerMessage,

    /// <summary>
    /// Confirmação automática do Kafka (enable.auto.commit) a cada AutoCommitIntervalMs, só de
    /// mensagens já tratadas (enable.auto.offset.store=false + StoreOffset). É o comportamento
    /// mais comum em aplicações Kafka. Numa saída ordenada (Close) a última posição é confirmada;
    /// numa falha súbita, o tratado desde a última confirmação é entregue de novo.
    /// </summary>
    Periodic,
}

using System.Threading.Channels;
using Confluent.Kafka;
using Lab.Messaging.Kafka;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>Kafka "a direito", com Confluent.Kafka. Este ficheiro é o que aparece no ecrã do laboratório.</summary>
public sealed class KafkaPlatform(IConfiguration config) : ILabPlatform
{
    private string Bootstrap(string env) => config[$"Environments:{env}:BootstrapServers"]!;

    public IReadOnlyList<LabMode> Modes { get; } =
    [
        new("range", "Grupo · Range",
            "Cada partição é lida por um só programa do grupo. Quando alguém entra ou sai, todos largam as partições e voltam a recebê-las."),
        new("cooperative", "Grupo · CooperativeSticky",
            "A mesma regra, mas quando alguém entra ou sai só mudam de dono as partições necessárias. As outras continuam a trabalhar."),
    ];

    public Task EnsureAsync(string env, IReadOnlyList<string> topics)
        => KafkaTopics.EnsureAsync(Bootstrap(env), topics.Select(t => (t, 3)));

    public ILabSender CreateSender(string env, string topic) => new Sender(Bootstrap(env), topic);

    private sealed class Sender(string bootstrap, string topic) : ILabSender
    {
        #region aula:enviar Enviar uma mensagem
        private readonly IProducer<string, string> _producer = new ProducerBuilder<string, string>(
            new ProducerConfig { BootstrapServers = bootstrap, LingerMs = 0, MessageTimeoutMs = 10000 }).Build();

        public async Task<int> SendAsync(string key, string body, int delaySeconds = 0)
        {
            // A chave decide a partição: a mesma máquina vai sempre para a mesma partição.
            var sent = await _producer.ProduceAsync(topic, new Message<string, string> { Key = key, Value = body });
            return sent.Partition.Value;
        }
        #endregion

        public ValueTask DisposeAsync()
        {
            _producer.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    public async Task ConsumeAsync(ConsumerSettings s, Action<WorkerLine> emit, ChannelReader<string> commands, CancellationToken ct)
    {
        #region aula:ligar Ligar um consumidor
        var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Bootstrap(s.Env),
            GroupId = s.Group,                 // o mesmo grupo divide o trabalho; outro grupo recebe tudo
            ClientId = s.Name,
            AutoOffsetReset = AutoOffsetReset.Latest,
            SessionTimeoutMs = 10000,          // sem sinal durante 10 s, o grupo considera-o morto
            EnableAutoOffsetStore = false,     // só se marca depois de processar
            EnableAutoCommit = true,
            AutoCommitIntervalMs = 5000,       // as marcas são gravadas de 5 em 5 s
            PartitionAssignmentStrategy = s.Mode == "cooperative"
                ? PartitionAssignmentStrategy.CooperativeSticky
                : PartitionAssignmentStrategy.Range,
        })
        .SetPartitionsAssignedHandler((_, list) => emit(new("part", Partitions: [.. list.Select(p => p.Partition.Value)])))
        .SetPartitionsRevokedHandler((_, list) => emit(new("revoked", Partitions: [.. list.Select(p => p.Partition.Value)])))
        .Build();

        consumer.Subscribe(s.Topic);
        #endregion

        using var deadLetters = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Bootstrap(s.Env) }).Build();
        try
        {
            while (!ct.IsCancellationRequested)
            {
                while (commands.TryRead(out var command))
                {
                    if (command.StartsWith("voltar ")) Rewind(consumer, int.Parse(command[7..]));
                }

                #region aula:receber Receber, processar e confirmar
                var result = consumer.Consume(TimeSpan.FromMilliseconds(100));
                if (result?.Message is null) continue;

                var source = $"p{result.Partition.Value}@{result.Offset.Value}";
                await ProcessAsync(result.Message.Key, result.Message.Value, source);

                consumer.StoreOffset(result);  // "li até aqui" (gravado no próximo commit automático)
                #endregion
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            consumer.Close();                  // saída ordenada: grava as marcas e avisa o grupo
            consumer.Dispose();
        }

        #region aula:erro Quando o processamento falha
        async Task ProcessAsync(string key, string body, string source)
        {
            // O Kafka não repete por nós: a aplicação insiste na MESMA mensagem, e a partição espera.
            for (var attempt = 1; attempt <= 3; attempt++)
            {
                await Task.Delay(Random.Shared.Next(s.WorkMs / 2, s.WorkMs * 3 / 2 + 1), ct); // trabalho simulado
                if (!body.Contains("ERRO"))
                {
                    emit(new("msg", key, body, source));
                    return;
                }

                emit(new("fail", key, body, source, Text: $"tentativa {attempt} de 3"));
                await Task.Delay(1500, ct);
            }

            // Fila de erros: é só outro topic, escrito pela aplicação.
            await deadLetters.ProduceAsync(s.Topic + ".dlq", new Message<string, string> { Key = key, Value = body }, ct);
            emit(new("dlq", key, body, source));
        }
        #endregion
    }

    #region aula:voltar Voltar a ler o que já passou
    private static void Rewind(IConsumer<string, string> consumer, int seconds)
    {
        if (consumer.Assignment.Count == 0) return;
        var since = new Timestamp(DateTime.UtcNow.AddSeconds(-seconds));
        // As mensagens continuam no topic: basta mudar a posição de leitura de cada partição.
        var offsets = consumer.OffsetsForTimes(
            consumer.Assignment.Select(p => new TopicPartitionTimestamp(p, since)), TimeSpan.FromSeconds(5));
        foreach (var offset in offsets.Where(o => o.Offset != Offset.End && o.Offset != Offset.Unset)) consumer.Seek(offset);
    }
    #endregion
}

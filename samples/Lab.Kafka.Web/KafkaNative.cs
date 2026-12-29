using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Lab.Messaging.Kafka;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>Modos de leitura do Kafka: grupo de consumidores sobre um topic com 3 partições.</summary>
public sealed class KafkaNative(IConfiguration config) : NativeLab
{
    private IProducer<string, string>? _producer;

    private string Bootstrap => config[$"Environments:{Env}:BootstrapServers"]!;
    private string Group => $"lab-nativo-{Run}";

    public override NativeInfo Info { get; } = new("Kafka",
        [
            new("range", "Grupo · rebalance total (Range)",
                "Cada partição pertence a um só consumidor do grupo. Quando alguém entra ou sai, todos largam as partições e voltam a recebê-las. Com 3 partições, o 4.º consumidor fica parado."),
            new("cooperative", "Grupo · rebalance incremental (CooperativeSticky)",
                "A mesma regra das partições, mas quando alguém entra ou sai só mudam de dono as partições necessárias; as outras continuam a trabalhar."),
        ],
        "Rejeitar: o consumidor volta atrás até essa posição. A partição espera e a ordem mantém-se.",
        "Voltar atrás: cada consumidor muda a sua posição nas partições para o instante escolhido e relê tudo daí.",
        "Entrega adiada não existe no Kafka. Os share groups (leitura tipo fila) existem no Kafka 4, mas a biblioteca Confluent.Kafka 2.16.0 para .NET não tem consumidor para eles.");

    protected override async Task OpenAsync()
    {
        await KafkaTopics.EnsureAsync(Bootstrap, [(Topic, 3)]);
        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = Bootstrap,
            MessageTimeoutMs = 10000,
            LingerMs = 0,
        }).Build();
    }

    protected override async Task PublishAsync(string body, string key, int? delaySeconds)
    {
        var sent = await _producer!.ProduceAsync(Topic, new Message<string, string> { Key = key, Value = body });
        CountLane(sent.Partition.Value);
    }

    protected override Task<NativeConsumer> CreateConsumerAsync(string name)
    {
        var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Bootstrap,
            GroupId = Group,
            ClientId = name,
            AutoOffsetReset = AutoOffsetReset.Earliest, // mensagens alheias à execução são ignoradas
            EnableAutoOffsetStore = false,
            EnableAutoCommit = true,
            AutoCommitIntervalMs = 1000,
            SessionTimeoutMs = 10000,
            PartitionAssignmentStrategy = Mode == "cooperative"
                ? PartitionAssignmentStrategy.CooperativeSticky
                : PartitionAssignmentStrategy.Range,
        })
        .SetPartitionsRevokedHandler((_, partitions) =>
        {
            if (partitions.Count > 0) Log($"{name} largou p{string.Join(",", partitions.Select(p => p.Partition.Value))}");
        })
        .Build();
        consumer.Subscribe(Topic);
        return Task.FromResult<NativeConsumer>(new Member(name, consumer, this));
    }

    public override Task RewindAsync(int seconds)
    {
        if (!Running) throw new InvalidOperationException("Escolha um modo e carregue em Começar.");
        var since = DateTime.UtcNow.AddSeconds(-Math.Clamp(seconds, 1, 3600));
        foreach (var member in Consumers.OfType<Member>()) member.RewindTo(since);
        Log($"voltar atrás {seconds} s");
        return Task.CompletedTask;
    }

    protected override async Task CloseAsync()
    {
        _producer?.Dispose();
        _producer = null;
        try
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build();
            await admin.DeleteGroupsAsync([Group], new DeleteGroupsOptions { RequestTimeout = TimeSpan.FromSeconds(5) });
        }
        catch (KafkaException)
        {
            // o broker apaga o grupo vazio mais tarde
        }
    }

    private sealed class Member : NativeConsumer
    {
        private readonly IConsumer<string, string> _consumer;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _loop;
        private long _rewindTicks;

        public Member(string name, IConsumer<string, string> consumer, NativeLab lab) : base(name)
        {
            _consumer = consumer;
            _loop = Task.Factory.StartNew(() => LoopAsync(lab), CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();
        }

        // O consumer só pode ser usado pela sua própria tarefa: aqui só se deixa o pedido.
        public void RewindTo(DateTime utc) => Interlocked.Exchange(ref _rewindTicks, utc.Ticks);

        private async Task LoopAsync(NativeLab lab)
        {
            var ct = _cts.Token;
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var ticks = Interlocked.Exchange(ref _rewindTicks, 0);
                    if (ticks != 0 && _consumer.Assignment.Count > 0)
                    {
                        var when = new Timestamp(new DateTime(ticks, DateTimeKind.Utc));
                        var offsets = _consumer.OffsetsForTimes(
                            _consumer.Assignment.Select(p => new TopicPartitionTimestamp(p, when)), TimeSpan.FromSeconds(5));
                        foreach (var offset in offsets.Where(o => o.Offset != Offset.End && o.Offset != Offset.Unset)) _consumer.Seek(offset);
                    }

                    var result = _consumer.Consume(TimeSpan.FromMilliseconds(100));
                    var mine = _consumer.Assignment.Select(p => p.Partition.Value).Order().ToList();
                    Assignment = mine.Count == 0 ? "sem partições" : "partições " + string.Join(",", mine);
                    Status = mine.Count == 0 ? "parado" : "ativo";
                    if (result?.Message is null) continue;

                    if (await lab.HandleAsync(this, result.Message.Value, ct)) _consumer.StoreOffset(result);
                    else _consumer.Seek(result.TopicPartitionOffset);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (KafkaException ex)
                {
                    lab.Log($"{Name}: {ex.Error.Reason}");
                    await Task.Delay(500);
                }
            }
        }

        public override async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            try { await _loop; } catch (Exception) { /* a terminar */ }
            try { _consumer.Close(); } catch (KafkaException) { /* a terminar */ }
            _consumer.Dispose();
            _cts.Dispose();
        }
    }
}

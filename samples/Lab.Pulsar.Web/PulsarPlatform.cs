using System.Collections.Concurrent;
using System.Threading.Channels;
using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;
using Lab.Messaging.Pulsar;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>Pulsar "a direito", com DotPulsar.</summary>
public sealed class PulsarPlatform(IConfiguration config) : ILabPlatform
{
    private string Value(string env, string key) => config[$"PulsarEnvironments:{env}:{key}"]!;
    private string Full(string env, string topic) => $"persistent://{Value(env, "Namespace")}/{topic}";

    public IReadOnlyList<LabMode> Modes { get; } =
    [
        new("exclusive", "Exclusive", "Só uma instância pode estar ligada. As outras são recusadas. A ordem é a do envio."),
        new("failover", "Failover", "Uma instância trabalha e as outras esperam. Se a ativa falhar, outra assume. A ordem mantém-se."),
        new("shared", "Shared", "Todas trabalham, sem limite de partições, mas as mensagens da mesma máquina podem chegar fora de ordem.", AllowsDelay: true),
        new("keyshared", "Key_Shared", "Todas trabalham e cada máquina vai sempre para a mesma instância, por isso a ordem mantém-se."),
    ];

    public async Task EnsureAsync(string env, IReadOnlyList<string> topics)
        => await PulsarAdmin.EnsureAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topics);

    public ILabSender CreateSender(string env, string topic) => new Sender(Value(env, "ServiceUrl"), Full(env, topic));

    public async Task<string> CreateGroupAsync(string env, string topic, string name, bool fromNow)
    {
        await PulsarAdmin.DeleteSubscriptionAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topic, name);
        if (fromNow) await PulsarAdmin.CreateSubscriptionAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topic, name);
        return name;
    }

    public async Task DeleteTopicsAsync(string env, IReadOnlyList<string> topics)
    {
        foreach (var topic in topics) await PulsarAdmin.DeleteTopicAsync(Value(env, "AdminUrl"), Value(env, "Namespace"), topic);
    }

    private sealed class Sender : ILabSender
    {
        private readonly IPulsarClient _client;
        private readonly IProducer<string> _producer;

        public Sender(string url, string topic)
        {
            _client = PulsarClient.Builder().ServiceUrl(new Uri(url)).Build();
            _producer = _client.NewProducer(Schema.String).Topic(topic).Create();
        }

        public async Task<int> SendAsync(string key, string body, int delaySeconds = 0)
        {
            var metadata = new MessageMetadata { Key = key };   // a chave é usada pelo modo Key_Shared
            if (delaySeconds > 0)                                // entrega adiada: o broker guarda e entrega depois
                metadata.DeliverAtTimeAsDateTimeOffset = DateTimeOffset.UtcNow.AddSeconds(delaySeconds);

            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await _producer.Send(metadata, body, limit.Token);
            return -1;                                           // topic sem partições
        }

        public async ValueTask DisposeAsync()
        {
            await _producer.DisposeAsync();
            await _client.DisposeAsync();
        }
    }

    public async Task ConsumeAsync(ConsumerSettings s, Action<WorkerLine> emit, ChannelReader<string> commands, CancellationToken ct)
    {
        await using var client = PulsarClient.Builder().ServiceUrl(new Uri(Value(s.Env, "ServiceUrl"))).Build();
        await using var consumer = client.NewConsumer(Schema.String)
            .Topic(Full(s.Env, s.Topic))
            .SubscriptionName(s.Group)          // a mesma subscrição divide o trabalho; outra recebe tudo
            .ConsumerName(s.Name)
            .SubscriptionType(s.Mode switch     // é AQUI que se escolhe o modo de leitura
            {
                "exclusive" => SubscriptionType.Exclusive,
                "failover" => SubscriptionType.Failover,
                "shared" => SubscriptionType.Shared,
                _ => SubscriptionType.KeyShared,
            })
            .InitialPosition(SubscriptionInitialPosition.Latest)
            .MessagePrefetchCount(10)
            .Create();

        var watch = WatchAsync(consumer, emit, ct);
        await using var deadLetters = client.NewProducer(Schema.String).Topic(Full(s.Env, s.Topic + ".dlq")).Create();
        var attempts = new ConcurrentDictionary<MessageId, int>();
        var orders = Task.Run(async () =>
        {
            await foreach (var command in commands.ReadAllAsync(ct))
            {
                if (command.StartsWith("voltar ")) await RewindAsync(consumer, int.Parse(command[7..]), ct);
            }
        }, ct);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var message = await consumer.Receive(ct);
                    await Task.Delay(Random.Shared.Next(s.WorkMs / 2, s.WorkMs * 3 / 2 + 1), ct); // trabalho simulado

                    if (message.Value().Contains("ERRO"))
                    {
                        await FailedAsync(message);
                        continue;
                    }

                    emit(new("msg", message.Key, message.Value()));
                    await consumer.Acknowledge(message.MessageId, ct);  // confirma ESTA mensagem
                }
                catch (Exception ex) when (!ct.IsCancellationRequested && !consumer.State.IsFinalState())
                {
                    emit(new("log", Text: ex.Message));
                    await Task.Delay(500, ct);
                }
            }
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
        }

        try { await Task.WhenAll(watch, orders); }
        catch (Exception) { /* a terminar */ }

        async Task FailedAsync(IMessage<string> message)
        {
            var attempt = Math.Max(attempts.AddOrUpdate(message.MessageId, 1, (_, n) => n + 1), (int)message.RedeliveryCount + 1);
            emit(new("fail", message.Key, message.Value(), Text: $"tentativa {attempt} de 3"));

            if (attempt < 3)
            {
                // Não se confirma: pede-se ao broker que a entregue outra vez. Entretanto seguem as outras.
                _ = Task.Run(async () =>
                {
                    await Task.Delay(1500, ct);
                    await consumer.RedeliverUnacknowledgedMessages([message.MessageId], ct);
                }, ct);
                return;
            }

            // Fila de erros: é só outro topic, escrito pela aplicação.
            await deadLetters.Send(new MessageMetadata { Key = message.Key }, message.Value()!, ct);
            await consumer.Acknowledge(message.MessageId, ct);
            emit(new("dlq", message.Key, message.Value()));
        }
    }

    private static async Task RewindAsync(IConsumer<string> consumer, int seconds, CancellationToken ct)
    {
        // Reposiciona a subscrição inteira no broker (depende da retenção configurada).
        await consumer.Seek(DateTimeOffset.UtcNow.AddSeconds(-seconds), ct);
    }

    /// <summary>Conta ao ecrã se o broker pôs este programa a trabalhar, em espera, ou o recusou.</summary>
    private static async Task WatchAsync(IConsumer<string> consumer, Action<WorkerLine> emit, CancellationToken ct)
    {
        var state = ConsumerState.Disconnected;
        var answered = false;
        _ = Task.Run(async () =>
        {
            await Task.Delay(3000, ct);
            // Recusado (2.º em Exclusive): o DotPulsar não desiste, fica a tentar e entra se o outro sair.
            if (!answered) emit(new("status", Text: "recusado"));
        }, ct);

        while (!ct.IsCancellationRequested)
        {
            state = await consumer.State.OnStateChangeFrom(state, ct);
            var text = state switch
            {
                ConsumerState.Active => "ativo",
                ConsumerState.Inactive => "em espera",
                ConsumerState.Faulted => "recusado",
                _ => null,
            };
            if (text is not null)
            {
                answered = true;
                emit(new("status", Text: text));
            }

            if (consumer.State.IsFinalState()) break;
        }
    }
}

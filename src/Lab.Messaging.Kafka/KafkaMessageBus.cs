using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Confluent.Kafka;

namespace Lab.Messaging.Kafka;

/// <summary>
/// Implementação Kafka de <see cref="IMessageBus"/>.
/// Assunto = topic. Grupo = consumer group. Pedido-resposta: o pedido leva "reply-to"
/// (topic de respostas) e "correlation-id"; quem responde envia a resposta para esse topic
/// com o mesmo "correlation-id"; quem pediu associa a resposta ao pedido por esse identificador.
/// </summary>
public sealed class KafkaMessageBus : ILabBus
{
    private readonly KafkaBusOptions _o;
    private readonly IProducer<string?, string> _producer;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<Reply>> _pending = new();
    private readonly List<KafkaSubscription> _subscriptions = [];
    private readonly SemaphoreSlim _inboxGate = new(1, 1);
    private readonly CancellationTokenSource _cts = new();
    private IConsumer<string?, string>? _inboxConsumer;
    private Task? _inboxTask;
    private int _disposed;

    public KafkaMessageBus(KafkaBusOptions options)
    {
        _o = options;
        _producer = new ProducerBuilder<string?, string>(new ProducerConfig
        {
            BootstrapServers = _o.BootstrapServers,
            ClientId = _o.InstanceName,
            Acks = Acks.All,              // só confirma depois de escrito em todas as réplicas em dia
            EnableIdempotence = true,     // evita duplicados se o envio for repetido por falha de rede
            MessageTimeoutMs = _o.MessageTimeoutMs,
            LingerMs = 0,                 // sem espera, como o cliente Pulsar: atrasos comparáveis
        })
        .SetErrorHandler((_, e) => Log($"erro do producer: {e.Reason}"))
        .Build();
    }

    public async Task PublishAsync(string subject, string body, string? key = null, CancellationToken ct = default)
    {
        await _producer.ProduceAsync(subject, NewMessage(key, body), ct);
    }

    public ISubscription Subscribe(string subject, string group, Func<Envelope, CancellationToken, Task> handler)
        => Start(subject, group, handler);

    #region aula:responder Responder a pedidos (lado do serviço)
    public ISubscription Respond(string subject, string group, Func<Envelope, CancellationToken, Task<Reply>> handler)
        => Start(subject, group, async (request, ct) =>
        {
            var replyTo = request.Header(MessageHeaders.ReplyTo);
    #endregion
            var correlationId = request.Header(MessageHeaders.CorrelationId);
            if (replyTo is null || correlationId is null)
            {
                Log($"[{group}] pedido sem reply-to ou correlation-id ignorado ({request.Source})");
                return;
            }

            // Quem pediu já desistiu: não vale a pena processar.
            if (long.TryParse(request.Header(MessageHeaders.ExpiresAt), NumberStyles.Integer, CultureInfo.InvariantCulture, out var expiresMs)
                && DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() > expiresMs)
            {
                Log($"[{group}] pedido expirado ignorado ({request.Source})");
                return;
            }

            Reply reply;
            try
            {
                reply = await handler(request, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                reply = Reply.Error(ex.Message);
            }

            var message = NewMessage(correlationId, reply.Body,
                (MessageHeaders.CorrelationId, correlationId),
                (MessageHeaders.Status, reply.Status.ToString()));
            await _producer.ProduceAsync(replyTo, message, ct);
        }, fromStart: true); // um grupo novo lê os pedidos já feitos; os expirados são ignorados acima

    #region aula:pedir Fazer um pedido e esperar a resposta
    public async Task<Reply> RequestAsync(string subject, string body, TimeSpan timeout, string? key = null, CancellationToken ct = default)
    {
        await EnsureInboxAsync(ct);

        var correlationId = Guid.NewGuid().ToString("N");
        var tcs = new TaskCompletionSource<Reply>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[correlationId] = tcs;
        try
        {
            var expiresAt = DateTimeOffset.UtcNow.Add(timeout).ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);
            var message = NewMessage(key, body,
                (MessageHeaders.ReplyTo, _o.InboxTopic),
                (MessageHeaders.CorrelationId, correlationId),
                (MessageHeaders.ExpiresAt, expiresAt));
            await _producer.ProduceAsync(subject, message, ct);

            try
            {
                return await tcs.Task.WaitAsync(timeout, ct);
            }
            catch (TimeoutException)
            {
                throw new RequestTimeoutException(subject, timeout);
            }
        }
        finally
        {
            _pending.TryRemove(correlationId, out _);
        }
    }
    #endregion

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();

        KafkaSubscription[] subscriptions;
        lock (_subscriptions)
        {
            subscriptions = [.. _subscriptions];
        }

        foreach (var subscription in subscriptions)
        {
            await subscription.DisposeAsync();
        }

        if (_inboxTask is not null)
        {
            try { await _inboxTask; } catch (Exception) { /* a terminar */ }
        }

        if (_inboxConsumer is not null)
        {
            try { _inboxConsumer.Close(); } catch (Exception) { /* a terminar */ }
            _inboxConsumer.Dispose();
        }

        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
        _cts.Dispose();
        _inboxGate.Dispose();
    }

    /// <summary>
    /// Só para laboratório: simula a morte súbita desta instância (processo terminado, PC desligado).
    /// Ninguém é avisado; o grupo só dá por isso depois do session timeout.
    /// </summary>
    public async Task AbandonAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();

        KafkaSubscription[] subscriptions;
        lock (_subscriptions)
        {
            subscriptions = [.. _subscriptions];
        }

        foreach (var subscription in subscriptions)
        {
            await subscription.AbandonAsync();
        }

        if (_inboxTask is not null)
        {
            try { await _inboxTask; } catch (Exception) { /* a terminar */ }
        }

        _inboxConsumer?.Dispose();
        _producer.Dispose(); // sem Flush
        _cts.Dispose();
        _inboxGate.Dispose();
    }

    private KafkaSubscription Start(string subject, string group, Func<Envelope, CancellationToken, Task> process, bool fromStart = false)
    {
        var periodic = _o.CommitMode == CommitMode.Periodic;
        var config = new ConsumerConfig
        {
            BootstrapServers = _o.BootstrapServers,
            GroupId = group,
            ClientId = $"{_o.InstanceName}-{group}",
            AutoOffsetReset = fromStart || _o.StartFromEarliest ? AutoOffsetReset.Earliest : AutoOffsetReset.Latest,
            SessionTimeoutMs = _o.SessionTimeoutMs,
        };
        if (periodic)
        {
            // Padrão do Kafka: o cliente confirma em segundo plano a cada intervalo,
            // mas só posições guardadas por StoreOffset (mensagens já tratadas).
            config.EnableAutoCommit = true;
            config.AutoCommitIntervalMs = _o.AutoCommitIntervalMs;
            config.EnableAutoOffsetStore = false;
        }
        else
        {
            config.EnableAutoCommit = false; // commit explícito depois de cada mensagem
        }

        var consumer = new ConsumerBuilder<string?, string>(config)
        .SetPartitionsAssignedHandler((_, partitions) =>
        {
            var list = partitions.Select(p => p.Partition.Value).OrderBy(p => p).ToList();
            Log($"[{group}] partições atribuídas: {Describe(list)}");
            _o.PartitionsAssigned?.Invoke(group, list);
        })
        .SetPartitionsRevokedHandler((_, partitions) =>
        {
            var list = partitions.Select(p => p.Partition.Value).OrderBy(p => p).ToList();
            Log($"[{group}] partições retiradas: {Describe(list)}");
            _o.PartitionsRevoked?.Invoke(group, list);
        })
        .SetErrorHandler((_, e) => Log($"[{group}] erro: {e.Reason}"))
        .Build();

        consumer.Subscribe(subject);
        var subscription = new KafkaSubscription(subject, group, consumer, process, Log, periodic,
            _o.MaxAttempts, TimeSpan.FromMilliseconds(_o.RetryDelayMs),
            (message, error, ct) => DeadLetterAsync(group, message, error, ct), _cts.Token);
        lock (_subscriptions)
        {
            _subscriptions.Add(subscription);
        }

        return subscription;
    }

    private async Task DeadLetterAsync(string group, Envelope message, Exception error, CancellationToken ct)
    {
        var copy = NewMessage(message.Key, message.Body,
            (MessageHeaders.DeadLetterGroup, group),
            (MessageHeaders.DeadLetterError, error.Message));
        await _producer.ProduceAsync(message.Subject + Delivery.DeadLetterSuffix, copy, ct);
        _o.DeadLettered?.Invoke(group, message, error.Message);
    }

    private async Task EnsureInboxAsync(CancellationToken ct)
    {
        if (_inboxTask is not null)
        {
            return;
        }

        await _inboxGate.WaitAsync(ct);
        try
        {
            if (_inboxTask is not null)
            {
                return;
            }

            List<int> partitions;
            using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _o.BootstrapServers }).Build())
            {
                var topic = admin.GetMetadata(_o.InboxTopic, TimeSpan.FromSeconds(10)).Topics.Single();
                if (topic.Error.IsError || topic.Partitions.Count == 0)
                {
                    throw new InvalidOperationException(
                        $"O topic de respostas '{_o.InboxTopic}' não está disponível ({topic.Error.Reason}). Corra o comando setup.");
                }

                partitions = topic.Partitions.Select(p => p.PartitionId).ToList();
            }

            // Lê o topic de respostas sem consumer group (Assign): cada instância vê todas as respostas
            // e fica só com as dos seus pedidos. Começa no fim atual, para não ler respostas antigas.
            var consumer = new ConsumerBuilder<string?, string>(new ConsumerConfig
            {
                BootstrapServers = _o.BootstrapServers,
                GroupId = $"lab-inbox-{_o.InstanceName}-{Guid.NewGuid():N}", // nunca faz commit nem entra num grupo
                ClientId = $"{_o.InstanceName}-inbox",
                EnableAutoCommit = false,
            }).Build();

            var start = partitions.Select(p =>
            {
                var tp = new TopicPartition(_o.InboxTopic, p);
                var high = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10)).High;
                return new TopicPartitionOffset(tp, high);
            }).ToList();
            consumer.Assign(start);

            _inboxConsumer = consumer;
            _inboxTask = Task.Factory.StartNew(
                () => InboxLoop(consumer, _cts.Token),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            Log($"respostas em '{_o.InboxTopic}', partições {Describe(partitions)}");
        }
        finally
        {
            _inboxGate.Release();
        }
    }

    private void InboxLoop(IConsumer<string?, string> consumer, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(ct);
                if (result?.Message is null)
                {
                    continue;
                }

                var reply = ToEnvelope(result);
                var correlationId = reply.Header(MessageHeaders.CorrelationId);
                if (correlationId is not null && _pending.TryGetValue(correlationId, out var tcs))
                {
                    var status = reply.Header(MessageHeaders.Status) == nameof(ReplyStatus.Error)
                        ? ReplyStatus.Error
                        : ReplyStatus.Ok;
                    tcs.TrySetResult(new Reply(status, reply.Body));
                }

                // Respostas de outras instâncias, ou que chegaram depois do tempo limite, são ignoradas.
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                Log($"[respostas] erro: {ex.Error.Reason}");
            }
        }
    }

    private Message<string?, string> NewMessage(string? key, string body, params (string Name, string Value)[] extra)
    {
        var headers = new Headers
        {
            { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString("N")) },
            { MessageHeaders.Sender, Encoding.UTF8.GetBytes(_o.InstanceName) },
        };
        foreach (var (name, value) in extra)
        {
            headers.Add(name, Encoding.UTF8.GetBytes(value));
        }

        return new Message<string?, string> { Key = key, Value = body, Headers = headers };
    }

    internal static Envelope ToEnvelope(ConsumeResult<string?, string> result)
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (result.Message.Headers is not null)
        {
            foreach (var header in result.Message.Headers)
            {
                headers[header.Key] = Encoding.UTF8.GetString(header.GetValueBytes());
            }
        }

        return new Envelope(
            result.Topic,
            result.Message.Key,
            result.Message.Value,
            headers,
            new DateTimeOffset(result.Message.Timestamp.UtcDateTime),
            $"p{result.Partition.Value}@{result.Offset.Value}");
    }

    private static string Describe(IEnumerable<int> partitions)
    {
        var list = partitions.OrderBy(p => p).ToList();
        return list.Count == 0 ? "nenhuma" : string.Join(",", list);
    }

    private void Log(string message) => _o.Log?.Invoke(message);
}

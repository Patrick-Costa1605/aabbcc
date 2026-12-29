using System.Collections.Concurrent;
using System.Globalization;
using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;

namespace Lab.Messaging.Pulsar;

/// <summary>
/// Implementação Pulsar de <see cref="IMessageBus"/>.
/// Assunto = topic. Grupo = subscrição Key_Shared (as instâncias repartem por chave, sem partições).
/// Pedido-resposta: cada instância que pede tem o seu próprio topic de respostas, não persistente.
/// </summary>
public sealed class PulsarMessageBus : ILabBus
{
    private readonly PulsarBusOptions _o;
    private readonly IPulsarClient _client;
    private readonly ConcurrentDictionary<string, Lazy<IProducer<string>>> _producers = new();
    private readonly ConcurrentDictionary<string, TaskCompletionSource<Reply>> _pending = new();
    private readonly List<PulsarSubscription> _subscriptions = [];
    private readonly SemaphoreSlim _inboxGate = new(1, 1);
    private readonly CancellationTokenSource _cts = new();
    private readonly string _inbox;
    private IConsumer<string>? _inboxConsumer;
    private Task? _inboxTask;
    private int _disposed;

    public PulsarMessageBus(PulsarBusOptions options)
    {
        _o = options;
        _inbox = $"non-persistent://{_o.Namespace}/lab.inbox-{_o.InstanceName}-{Guid.NewGuid():N}";
        _client = PulsarClient.Builder()
            .ServiceUrl(new Uri(_o.ServiceUrl))
            .ExceptionHandler(context => _o.Log?.Invoke($"erro do cliente: {context.Exception.Message}"))
            .Build();
    }

    public Task PublishAsync(string subject, string body, string? key = null, CancellationToken ct = default)
        => SendAsync(_o.Topic(subject), body, key, ct);

    public ISubscription Subscribe(string subject, string group, Func<Envelope, CancellationToken, Task> handler)
        => Start(subject, group, handler, _o.StartFromEarliest, _o.PeriodicAck);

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

            await SendAsync(replyTo, reply.Body, correlationId, ct,
                (MessageHeaders.CorrelationId, correlationId),
                (MessageHeaders.Status, reply.Status.ToString()));
        }, fromStart: true, periodicAck: false);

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
            await SendAsync(_o.Topic(subject), body, key, ct,
                (MessageHeaders.ReplyTo, _inbox),
                (MessageHeaders.CorrelationId, correlationId),
                (MessageHeaders.ExpiresAt, expiresAt));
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

    public ValueTask DisposeAsync() => new(CloseAsync(abandon: false));

    /// <summary>
    /// Morte súbita: fecha a ligação sem confirmar o que falta. Ao contrário do Kafka (session timeout),
    /// o broker Pulsar volta a entregar logo que a ligação cai. Um PC desligado na tomada demoraria mais.
    /// </summary>
    public Task AbandonAsync() => CloseAsync(abandon: true);

    private async Task CloseAsync(bool abandon)
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();

        PulsarSubscription[] subscriptions;
        lock (_subscriptions)
        {
            subscriptions = [.. _subscriptions];
        }

        foreach (var subscription in subscriptions)
        {
            await subscription.CloseAsync(abandon);
        }

        if (_inboxTask is not null)
        {
            try { await _inboxTask; } catch (Exception) { /* a terminar */ }
        }

        if (_inboxConsumer is not null) await _inboxConsumer.DisposeAsync();
        foreach (var producer in _producers.Values.Where(p => p.IsValueCreated))
        {
            await producer.Value.DisposeAsync();
        }

        await _client.DisposeAsync();
    }

    private PulsarSubscription Start(string subject, string group, Func<Envelope, CancellationToken, Task> process,
        bool fromStart, bool periodicAck)
    {
        var consumer = _client.NewConsumer(Schema.String)
            .Topic(_o.Topic(subject))
            .SubscriptionName(group)
            .SubscriptionType(SubscriptionType.KeyShared)
            .ConsumerName($"{_o.InstanceName}-{Guid.NewGuid():N}")
            .InitialPosition(fromStart ? SubscriptionInitialPosition.Earliest : SubscriptionInitialPosition.Latest)
            .MessagePrefetchCount(100)
            .Create();

        var subscription = new PulsarSubscription(subject, group, consumer, process, _o,
            (message, error, ct) => DeadLetterAsync(group, message, error, ct),
            periodicAck, _cts.Token);
        lock (_subscriptions)
        {
            _subscriptions.Add(subscription);
        }

        return subscription;
    }

    private async Task DeadLetterAsync(string group, Envelope message, Exception error, CancellationToken ct)
    {
        await SendAsync(_o.Topic(message.Subject + Delivery.DeadLetterSuffix), message.Body, message.Key, ct,
            (MessageHeaders.DeadLetterGroup, group),
            (MessageHeaders.DeadLetterError, error.Message));
        _o.DeadLettered?.Invoke(group, message, error.Message);
    }

    private async Task SendAsync(string topic, string body, string? key, CancellationToken ct,
        params (string Name, string Value)[] extra)
    {
        var producer = _producers.GetOrAdd(topic, t => new Lazy<IProducer<string>>(
            () => _client.NewProducer(Schema.String).Topic(t).Create())).Value;

        var metadata = new MessageMetadata();
        if (key is not null) metadata.Key = key;
        metadata[MessageHeaders.MessageId] = Guid.NewGuid().ToString("N");
        metadata[MessageHeaders.Sender] = _o.InstanceName;
        foreach (var (name, value) in extra)
        {
            metadata[name] = value;
        }

        // Com o broker em baixo o cliente fica a tentar: limita a espera, como o message.timeout do Kafka.
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(TimeSpan.FromSeconds(10));
        try
        {
            await producer.Send(metadata, body, limit.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException($"O Pulsar não confirmou o envio para '{topic}' em 10 s.");
        }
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

            var consumer = _client.NewConsumer(Schema.String)
                .Topic(_inbox)
                .SubscriptionName("respostas")
                .SubscriptionType(SubscriptionType.Exclusive)
                .Create();

            // Um topic não persistente não guarda nada: só se pede depois de já estar a ouvir.
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            limit.CancelAfter(TimeSpan.FromSeconds(10));
            await consumer.State.OnStateChangeTo(ConsumerState.Active, limit.Token);

            _inboxConsumer = consumer;
            _inboxTask = Task.Run(() => InboxLoopAsync(consumer, _cts.Token), CancellationToken.None);
        }
        finally
        {
            _inboxGate.Release();
        }
    }

    private async Task InboxLoopAsync(IConsumer<string> consumer, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var message = await consumer.Receive(ct);
                var value = message.Value();
                if (message.Properties.TryGetValue(MessageHeaders.CorrelationId, out var id) && _pending.TryGetValue(id, out var tcs))
                {
                    var status = message.Properties.TryGetValue(MessageHeaders.Status, out var s) && s == nameof(ReplyStatus.Error)
                        ? ReplyStatus.Error
                        : ReplyStatus.Ok;
                    tcs.TrySetResult(new Reply(status, value));
                }

                await consumer.Acknowledge(message.MessageId, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Log($"[respostas] erro: {ex.Message}");
                try { await Task.Delay(1000, ct); } catch (OperationCanceledException) { break; }
            }
        }
    }

    private void Log(string message) => _o.Log?.Invoke(message);
}

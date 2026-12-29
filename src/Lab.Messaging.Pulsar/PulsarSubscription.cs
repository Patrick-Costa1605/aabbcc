using System.Buffers;
using System.Collections.Concurrent;
using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;

namespace Lab.Messaging.Pulsar;

/// <summary>Ciclo de leitura de um consumer: recebe, processa (com retentativas), confirma.</summary>
internal sealed class PulsarSubscription : ISubscription
{
    private readonly IConsumer<string> _consumer;
    private readonly PulsarBusOptions _o;
    private readonly Func<Envelope, Exception, CancellationToken, Task> _deadLetter;
    private readonly CancellationTokenSource _cts;
    private readonly ConcurrentQueue<MessageId> _toAck = new();
    private readonly bool _periodic;
    private readonly Task _loop;
    private readonly Task _ackLoop;
    private readonly ConcurrentDictionary<MessageId, int> _attempts = new();
    private int _disposed;

    public PulsarSubscription(string subject, string group, IConsumer<string> consumer,
        Func<Envelope, CancellationToken, Task> process, PulsarBusOptions options,
        Func<Envelope, Exception, CancellationToken, Task> deadLetter, bool periodicAck, CancellationToken busToken)
    {
        Subject = subject;
        Group = group;
        _consumer = consumer;
        _o = options;
        _deadLetter = deadLetter;
        _periodic = periodicAck;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(busToken);
        var ct = _cts.Token;
        _loop = Task.Run(() => RunAsync(process, ct), CancellationToken.None);
        _ackLoop = periodicAck ? Task.Run(() => AckLoopAsync(ct), CancellationToken.None) : Task.CompletedTask;
    }

    public string Subject { get; }

    public string Group { get; }

    private async Task RunAsync(Func<Envelope, CancellationToken, Task> process, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var message = await _consumer.Receive(ct);
                var envelope = ToEnvelope(message);
                try
                {
                    await process(envelope, ct);
                    _attempts.TryRemove(message.MessageId, out _);
                }
                catch (Exception error) when (!ct.IsCancellationRequested)
                {
                    // O broker conta as reentregas; a contagem local cobre os casos em que não o faz.
                    var attempt = Math.Max(_attempts.AddOrUpdate(message.MessageId, 1, (_, n) => n + 1), (int)message.RedeliveryCount + 1);
                    _o.Log?.Invoke($"[{Group}] erro ao processar {envelope.Source} (tentativa {attempt}/{_o.MaxAttempts}): {error.Message}");
                    if (attempt < _o.MaxAttempts)
                    {
                        // Sem confirmar: pede-se ao broker que a entregue outra vez, e entretanto seguem as outras.
                        _ = RedeliverLaterAsync(message.MessageId, ct);
                        continue;
                    }

                    await _deadLetter(envelope, error, ct); // se falhar, fica por confirmar
                    _attempts.TryRemove(message.MessageId, out _);
                }

                if (_periodic) _toAck.Enqueue(message.MessageId);
                else await _consumer.Acknowledge(message.MessageId, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break; // sem confirmação: a mensagem volta a ser entregue
            }
            catch (Exception ex)
            {
                _o.Log?.Invoke($"[{Group}] erro: {ex.Message}");
                try { await Task.Delay(1000, ct); } catch (OperationCanceledException) { break; }
            }
        }
    }

    private async Task RedeliverLaterAsync(MessageId id, CancellationToken ct)
    {
        try
        {
            await Task.Delay(_o.RetryDelayMs, ct);
            await _consumer.RedeliverUnacknowledgedMessages([id], ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            _o.Log?.Invoke($"[{Group}] pedido de reentrega falhou: {ex.Message}");
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task AckLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_o.AckIntervalMs, ct);
                await FlushAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _o.Log?.Invoke($"[{Group}] confirmação falhou: {ex.Message}");
            }
        }
    }

    private async Task FlushAsync(CancellationToken ct)
    {
        while (_toAck.TryDequeue(out var id))
        {
            await _consumer.Acknowledge(id, ct);
        }
    }

    private Envelope ToEnvelope(IMessage<string> message) => new(
        Subject,
        message.HasKey ? message.Key : null,
        message.Value(),
        new Dictionary<string, string>(message.Properties, StringComparer.Ordinal),
        message.HasEventTime ? message.EventTimeAsDateTimeOffset : message.PublishTimeAsDateTimeOffset,
        $"{message.MessageId.LedgerId}:{message.MessageId.EntryId}");

    public ValueTask DisposeAsync() => new(CloseAsync(abandon: false));

    public async Task CloseAsync(bool abandon)
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();
        try { await _loop; await _ackLoop; } catch (Exception) { /* a terminar */ }

        if (!abandon)
        {
            try
            {
                using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await FlushAsync(limit.Token);
            }
            catch (Exception) { /* o que não for confirmado é entregue de novo */ }
        }

        await _consumer.DisposeAsync();
        _cts.Dispose();
    }
}

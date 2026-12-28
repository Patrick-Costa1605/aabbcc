using Confluent.Kafka;

namespace Lab.Messaging.Kafka;

/// <summary>Ciclo de leitura de um consumer: lê, processa, confirma (commit).</summary>
internal sealed class KafkaSubscription : ISubscription
{
    private readonly IConsumer<string?, string> _consumer;
    private readonly CancellationTokenSource _cts;
    private readonly Action<string> _log;
    private readonly Task _loop;
    private readonly bool _periodic;
    private int _disposed;

    public KafkaSubscription(
        string subject,
        string group,
        IConsumer<string?, string> consumer,
        Func<Envelope, CancellationToken, Task> process,
        Action<string> log,
        bool periodicCommit,
        CancellationToken busToken)
    {
        Subject = subject;
        Group = group;
        _consumer = consumer;
        _log = log;
        _periodic = periodicCommit;
        _cts = CancellationTokenSource.CreateLinkedTokenSource(busToken);
        _loop = Task.Factory.StartNew(
            () => RunAsync(process, _cts.Token),
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default).Unwrap();
    }

    public string Subject { get; }

    public string Group { get; }

    private async Task RunAsync(Func<Envelope, CancellationToken, Task> process, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            ConsumeResult<string?, string>? result;
            try
            {
                result = _consumer.Consume(ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                _log($"[{Group}] {ex.Error.Reason}");
                if (ex.Error.IsFatal)
                {
                    break;
                }

                try { await Task.Delay(1000, ct); } catch (OperationCanceledException) { break; }
                continue;
            }

            if (result?.Message is null || result.IsPartitionEOF)
            {
                continue;
            }

            try
            {
                await process(KafkaMessageBus.ToEnvelope(result), ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break; // sem commit: a mensagem volta a ser entregue a outra instância
            }
            catch (Exception ex)
            {
                // Decisão do laboratório: regista e avança, para não bloquear a partição.
                _log($"[{Group}] erro ao processar p{result.Partition.Value}@{result.Offset.Value}: {ex.Message}");
            }

            try
            {
                if (_periodic)
                {
                    // Só marca como tratada; o Kafka confirma no próximo intervalo automático.
                    _consumer.StoreOffset(result);
                }
                else
                {
                    _consumer.Commit(result);
                }
            }
            catch (KafkaException ex)
            {
                // Ex.: a partição foi retirada entretanto (reatribuição). A mensagem volta a ser entregue.
                _log($"[{Group}] confirmação falhou: {ex.Error.Reason}");
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();
        try { await _loop; } catch (Exception) { /* a terminar */ }

        try { _consumer.Close(); } catch (Exception) { /* sai do grupo de forma ordenada */ }
        _consumer.Dispose();
        _cts.Dispose();
    }

    /// <summary>
    /// Simula uma falha súbita: pára sem Close. O grupo não é avisado e só reatribui
    /// as partições depois do session timeout. O que estava a ser processado não é confirmado.
    /// </summary>
    public async Task AbandonAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _cts.Cancel();
        try { await _loop; } catch (Exception) { /* a terminar */ }

        _consumer.Dispose(); // sem Close: não avisa o coordenador do grupo
        _cts.Dispose();
    }
}

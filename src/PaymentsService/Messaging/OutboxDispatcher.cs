// Transactional Outbox Payments Service: публикует результаты оплаты в JetStream.
//
// Как работает:
//   1. опрашивает таблицу outbox (неопубликованные строки, до 20 за раз);
//   2. публикует сообщение с Nats-Msg-Id = message_id;
//   3. отмечает строки опубликованными отдельным коммитом.
//
// Принцип тот же, что в Orders: публикация после коммита, повтор при падении
// между publish и отметкой безопасен — потребитель идемпотентен.

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using NATS.Client.JetStream;
using NATS.Client.Serializers.Json;
using PaymentsService.Data;
using PaymentsService.Domain;

namespace PaymentsService.Messaging;

public sealed class OutboxDispatcher : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(200);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly NatsJSContext _jetStream;
    private readonly ILogger<OutboxDispatcher> _logger;

    public OutboxDispatcher(
        IServiceScopeFactory scopeFactory,
        NatsJSContext jetStream,
        ILogger<OutboxDispatcher> logger)
    {
        _scopeFactory = scopeFactory;
        _jetStream = jetStream;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Outbox dispatcher started");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DispatchBatchAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox dispatch failed, will retry");
            }

            try
            {
                await Task.Delay(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task DispatchBatchAsync(CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();

        var batch = await db.OutboxMessages
            .Where(m => m.PublishedAtUtc == null)
            .OrderBy(m => m.CreatedAtUtc)
            .Take(20)
            .ToListAsync(cancellationToken);

        if (batch.Count == 0)
        {
            return;
        }

        foreach (var row in batch)
        {
            var message = JsonSerializer.Deserialize<PaymentResult>(row.Payload)
                ?? throw new InvalidOperationException($"Outbox row {row.Id} has invalid payload");

            await _jetStream.PublishAsync(
                row.Subject,
                message,
                NatsJsonSerializer<PaymentResult>.Default,
                new NatsJSPubOpts { MsgId = row.MessageId },
                null,
                cancellationToken);

            row.PublishedAtUtc = DateTime.UtcNow;
        }

        await db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Published {Count} outbox message(s)", batch.Count);
    }
}

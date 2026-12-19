// Transactional Outbox Orders Service: публикует неопубликованные строки из
// outbox_messages в JetStream и помечает их опубликованными.
//
// Как работает:
//   1. опрашивает таблицу outbox (неопубликованные строки, до 20 за раз);
//   2. публикует сообщение с Nats-Msg-Id = message_id;
//   3. отмечает строки опубликованными отдельным коммитом.
//
// Падение между публикацией и отметкой приводит к повторной публикации —
// это допустимо: потребитель идемпотентен (at-least-once -> effectively exactly-once).

using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.Serializers.Json;
using OrdersService.Data;
using OrdersService.Domain;

namespace OrdersService.Messaging;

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
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();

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
            var message = JsonSerializer.Deserialize<PaymentRequested>(row.Payload)
                ?? throw new InvalidOperationException($"Outbox row {row.Id} has invalid payload");

            await _jetStream.PublishAsync(
                row.Subject,
                message,
                NatsJsonSerializer<PaymentRequested>.Default,
                new NatsJSPubOpts { MsgId = row.MessageId },
                null,
                cancellationToken);

            row.PublishedAtUtc = DateTime.UtcNow;
        }

        // Отметка «опубликовано» — отдельным коммитом: если упасть после публикации, сообщение уйдёт повторно, а Inbox в Payments отсечёт дубль.
        await db.SaveChangesAsync(cancellationToken);

        _logger.LogInformation("Published {Count} outbox message(s)", batch.Count);
    }
}

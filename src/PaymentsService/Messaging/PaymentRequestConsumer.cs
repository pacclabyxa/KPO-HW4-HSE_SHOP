// Потребитель запросов на оплату (Payments <- Orders).
//
// Гарантии:
//   1. доставка at-least-once: JetStream, explicit ack, ределивери после падения;
//   2. Inbox: вставка в inbox_messages с ON CONFLICT DO NOTHING в той же транзакции,
//      что и списание — дубль сообщения не обрабатывается;
//   3. order_payments с PK по order_id — деньги за заказ списываются не более одного
//      раза (effectively exactly-once);
//   4. списание — атомарная CAS-инструкция UPDATE ... WHERE balance >= amount,
//      параллельные операции по балансу не «ломают» учёт.

using Microsoft.EntityFrameworkCore;
using NATS.Client.JetStream;
using NATS.Client.Serializers.Json;
using PaymentsService.Data;
using PaymentsService.Domain;

namespace PaymentsService.Messaging;

public sealed class PaymentRequestConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly NatsJSContext _jetStream;
    private readonly ILogger<PaymentRequestConsumer> _logger;

    public PaymentRequestConsumer(
        IServiceScopeFactory scopeFactory,
        NatsJSContext jetStream,
        ILogger<PaymentRequestConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _jetStream = jetStream;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        INatsJSConsumer consumer;
        while (true)
        {
            try
            {
                consumer = await _jetStream.GetConsumerAsync(Bus.Stream, "payments-inbox", stoppingToken);
                break;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Consumer payments-inbox is not ready yet, retrying...");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        _logger.LogInformation("Listening for payment requests on {Subject}", Bus.PaymentRequested);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await foreach (var msg in consumer.FetchAsync<PaymentRequested>(
                                   new NatsJSFetchOpts { MaxMsgs = 1, Expires = TimeSpan.FromSeconds(5) },
                                   NatsJsonSerializer<PaymentRequested>.Default,
                                   stoppingToken))
                {
                    try
                    {
                        await ProcessAsync(msg.Data, stoppingToken);
                        await msg.AckAsync(null, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        // Сообщение не ack-ается -> JetStream доставит его повторно, а Inbox сделает повтор безопасным.
                        _logger.LogError(ex, "Failed to process payment request {MessageId}", msg.Data.MessageId);
                        await msg.NakAsync(null, stoppingToken);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Fetch from JetStream failed, reconnecting...");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task ProcessAsync(PaymentRequested request, CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<PaymentsDbContext>();

        var now = DateTime.UtcNow;
        await using var tx = await db.Database.BeginTransactionAsync(cancellationToken);

        // 1. Inbox: первичный ключ по message_id отсекает повторную доставку.
        var inboxInserted = await db.Database.ExecuteSqlAsync(
            $"""
             INSERT INTO inbox_messages (message_id, processed_at_utc)
             VALUES ({request.MessageId}, {now})
             ON CONFLICT (message_id) DO NOTHING
             """,
            cancellationToken);

        if (inboxInserted == 0)
        {
            _logger.LogInformation("Duplicate message {MessageId} ignored (inbox)", request.MessageId);
            await tx.CommitAsync(cancellationToken);
            return;
        }

        // 2. Журнал списаний: первичный ключ по order_id — ровно одно списание на заказ.
        var paymentInserted = await db.Database.ExecuteSqlAsync(
            $"""
             INSERT INTO order_payments (order_id, amount, status, processed_at_utc)
             VALUES ({request.OrderId}, {request.Amount}, {PaymentStatus.Processing}, {now})
             ON CONFLICT (order_id) DO NOTHING
             """,
            cancellationToken);

        if (paymentInserted == 0)
        {
            _logger.LogInformation(
                "Order {OrderId} was already processed, ignoring message {MessageId}",
                request.OrderId, request.MessageId);
            await tx.CommitAsync(cancellationToken);
            return;
        }

        // 3. Списание: атомарная compare-and-swap инструкция над балансом — 0 строк, если счёта нет или денег недостаточно; никакого read-then-write в приложении, коллизии параллельных операций исключены.
        var accountId = await db.Accounts
            .AsNoTracking()
            .Where(a => a.UserId == request.UserId)
            .Select(a => a.Id)
            .FirstOrDefaultAsync(cancellationToken);

        string outcome;
        string? reason;

        if (accountId == Guid.Empty)
        {
            outcome = PaymentOutcome.Failed;
            reason = "account_not_found";
        }
        else
        {
            var charged = await db.Database.ExecuteSqlAsync(
                $"""
                 UPDATE accounts
                 SET balance = balance - {request.Amount}
                 WHERE id = {accountId} AND balance >= {request.Amount}
                 """,
                cancellationToken);

            if (charged == 1)
            {
                outcome = PaymentOutcome.Paid;
                reason = null;
            }
            else
            {
                outcome = PaymentOutcome.Failed;
                reason = "insufficient_funds";
            }
        }

        await db.Database.ExecuteSqlAsync(
            $"""
             UPDATE order_payments
             SET status = {outcome}
             WHERE order_id = {request.OrderId}
             """,
            cancellationToken);

        // 4. Результат уходит через Outbox — той же транзакцией, что и списание.
        var result = new PaymentResult(
            Guid.NewGuid().ToString(),
            request.OrderId,
            request.UserId,
            request.Amount,
            outcome,
            reason,
            now);

        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = Guid.NewGuid(),
            MessageId = result.MessageId,
            Subject = Bus.PaymentResult,
            Payload = System.Text.Json.JsonSerializer.Serialize(result),
            CreatedAtUtc = now,
        });

        await db.SaveChangesAsync(cancellationToken);
        await tx.CommitAsync(cancellationToken);

        _logger.LogInformation(
            "Order {OrderId}: {Outcome} ({Reason}), message {MessageId}",
            request.OrderId, outcome, reason ?? "-", request.MessageId);
    }
}

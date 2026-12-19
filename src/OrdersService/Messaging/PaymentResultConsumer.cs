// Потребитель результата оплаты (Orders <- Payments).
//
// Обновляет статус заказа по событию от Payments. Доставка at-least-once,
// поэтому обновление идемпотентно: UPDATE выполняется только из PENDING,
// дубль события не находит строк и превращается в no-op.

using Microsoft.EntityFrameworkCore;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.Serializers.Json;
using OrdersService.Data;
using OrdersService.Domain;

namespace OrdersService.Messaging;

public sealed class PaymentResultConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly NatsJSContext _jetStream;
    private readonly ILogger<PaymentResultConsumer> _logger;

    public PaymentResultConsumer(
        IServiceScopeFactory scopeFactory,
        NatsJSContext jetStream,
        ILogger<PaymentResultConsumer> logger)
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
                consumer = await _jetStream.GetConsumerAsync(Bus.Stream, "orders-status", stoppingToken);
                break;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Consumer orders-status is not ready yet, retrying...");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        _logger.LogInformation("Listening for payment results on {Subject}", Bus.PaymentResult);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await foreach (var msg in consumer.FetchAsync<PaymentResult>(
                                   new NatsJSFetchOpts { MaxMsgs = 1, Expires = TimeSpan.FromSeconds(5) },
                                   NatsJsonSerializer<PaymentResult>.Default,
                                   stoppingToken))
                {
                    try
                    {
                        await ApplyResultAsync(msg.Data, stoppingToken);
                        await msg.AckAsync(null, stoppingToken);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        // Не ack-аем: сообщение будет доставлено повторно (at-least-once), а идемпотентный UPDATE сделает повтор безопасным.
                        _logger.LogError(ex, "Failed to apply payment result for order {OrderId}", msg.Data.OrderId);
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

    private async Task ApplyResultAsync(PaymentResult result, CancellationToken cancellationToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();

        var status = result.Outcome == PaymentOutcome.Paid ? OrderStatus.Paid : OrderStatus.Failed;
        var now = DateTime.UtcNow;

        // Идемпотентный переход: выполняется только из PENDING, дубль события не находит строк и превращается в no-op.
        var updated = await db.Database.ExecuteSqlAsync(
            $"""
             UPDATE orders
             SET status = {status}, updated_at_utc = {now}
             WHERE id = {result.OrderId} AND status = {OrderStatus.Pending}
             """,
            cancellationToken);

        if (updated > 0)
        {
            _logger.LogInformation(
                "Order {OrderId} moved to {Status} (message {MessageId})",
                result.OrderId, status, result.MessageId);
        }
        else
        {
            _logger.LogInformation(
                "Order {OrderId} is not PENDING anymore, ignoring duplicate result {MessageId}",
                result.OrderId, result.MessageId);
        }
    }
}

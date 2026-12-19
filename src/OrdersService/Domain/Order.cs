// Доменные типы Orders Service: заказ, строка outbox и контракты шины сообщений.
//
// Заказ переходит PENDING -> PAID | FAILED; запрос на оплату уходит в Payments
// через Transactional Outbox, а результат возвращается отдельным событием.

namespace OrdersService.Domain;

// Заказ. Статусная машина: PENDING -> PAID | FAILED.
public class Order
{
    public Guid Id { get; set; }
    public string UserId { get; set; } = "";
    public decimal Amount { get; set; }
    public string Status { get; set; } = OrderStatus.Pending;
    public DateTime CreatedAtUtc { get; set; }
    public DateTime UpdatedAtUtc { get; set; }
}

public static class OrderStatus
{
    public const string Pending = "PENDING";
    public const string Paid = "PAID";
    public const string Failed = "FAILED";
}

// Строка Transactional Outbox: пишется в той же транзакции, что и заказ, поэтому заказ и «намерение оплатить» не могут разойтись.
public class OutboxMessage
{
    public Guid Id { get; set; }

    // Идентификатор сообщения — он же ключ идемпотентности в JetStream (Nats-Msg-Id).
    public string MessageId { get; set; } = "";

    public string Subject { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime CreatedAtUtc { get; set; }

    // Не NULL = уже опубликовано, NULL = ждёт публикации.
    public DateTime? PublishedAtUtc { get; set; }
}

// Шина сообщений: субъекты и stream JetStream одинаковы для обоих сервисов.
public static class Bus
{
    public const string Stream = "VYSHMARKET";

    // Orders -> Payments: «оплати этот заказ».
    public const string PaymentRequested = "payments.order.created";

    // Payments -> Orders: «оплата прошла / не прошла».
    public const string PaymentResult = "payments.order.result";
}

// Запрос на оплату (Orders -> Payments).
public sealed record PaymentRequested(
    string MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    DateTime CreatedAtUtc);

// Результат оплаты (Payments -> Orders).
public sealed record PaymentResult(
    string MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    string Outcome,
    string? Reason,
    DateTime CreatedAtUtc);

// Исходы оплаты в поле PaymentResult.Outcome.
public static class PaymentOutcome
{
    public const string Paid = "PAID";
    public const string Failed = "FAILED";
}

// Контекст базы данных Orders Service: заказы и таблица Transactional Outbox.
//
// Схема создаётся при старте через EnsureCreated, имена таблиц и колонок —
// snake_case (UseSnakeCaseNamingConvention в Program.cs), чтобы совпадать
// с сырым SQL в диспетчере и консьюмерах.

using Microsoft.EntityFrameworkCore;
using OrdersService.Domain;

namespace OrdersService.Data;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(e =>
        {
            e.HasKey(o => o.Id);
            e.Property(o => o.UserId).IsRequired().HasMaxLength(100);
            e.Property(o => o.Amount).HasPrecision(18, 2);
            e.Property(o => o.Status).IsRequired().HasMaxLength(20);
            e.HasIndex(o => o.UserId);
        });

        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.HasKey(m => m.Id);
            e.Property(m => m.MessageId).IsRequired().HasMaxLength(100);
            e.HasIndex(m => m.MessageId).IsUnique();
            e.Property(m => m.Subject).IsRequired().HasMaxLength(200);
            e.Property(m => m.Payload).IsRequired();
            e.HasIndex(m => m.PublishedAtUtc);
        });
    }
}

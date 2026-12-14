package dev.outboxtemplate.example;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record OrderData(String sku, int amountCents) {
    }

    private final JdbcClient jdbc;

    public OrderRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID id, String sku, int amountCents) {
        jdbc.sql("""
                INSERT INTO example_orders (id, status, sku, amount_cents)
                VALUES (:id, 'CREATED', :sku, :amountCents)
                """)
                .param("id", id)
                .param("sku", sku)
                .param("amountCents", amountCents)
                .update();
    }

    /** Atomic Postgres CAS: CREATED -> PROCESSING (only 1 concurrent caller wins). */
    public Optional<OrderData> tryStartProcessing(UUID id) {
        return jdbc.sql("""
                UPDATE example_orders
                SET status = 'PROCESSING',
                    updated_at = now()
                WHERE id = :id
                  AND status = 'CREATED'
                RETURNING sku, amount_cents
                """)
                .param("id", id)
                .query((rs, rowNum) -> new OrderData(rs.getString("sku"), rs.getInt("amount_cents")))
                .optional();
    }

    public void markShipped(UUID id) {
        jdbc.sql("""
                UPDATE example_orders
                SET status = 'SHIPPED',
                    updated_at = now()
                WHERE id = :id
                  AND status = 'PROCESSING'
                """)
                .param("id", id)
                .update();
    }

    public void markFailed(UUID id) {
        jdbc.sql("""
                UPDATE example_orders
                SET status = 'FAILED',
                    updated_at = now()
                WHERE id = :id
                  AND status = 'PROCESSING'
                """)
                .param("id", id)
                .update();
    }

    public void markProcessingForRedrive(UUID id) {
        jdbc.sql("""
                UPDATE example_orders
                SET status = 'PROCESSING',
                    updated_at = now()
                WHERE id = :id
                  AND status = 'FAILED'
                """)
                .param("id", id)
                .update();
    }

    public OrderStatus findStatus(UUID id) {
        String status = jdbc.sql("SELECT status FROM example_orders WHERE id = :id")
                .param("id", id)
                .query(String.class)
                .single();
        return OrderStatus.valueOf(status);
    }
}

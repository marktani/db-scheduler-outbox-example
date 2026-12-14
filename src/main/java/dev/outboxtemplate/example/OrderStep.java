package dev.outboxtemplate.example;

import java.util.Optional;

/**
 * Toy e-commerce fulfillment steps illustrating compile-time step safety via an enum
 * while persisting plain Strings inside Postgres JSON.
 */
public enum OrderStep {
    RESERVE_INVENTORY,
    CHARGE_PAYMENT,
    CREATE_SHIPMENT;

    public Optional<OrderStep> next() {
        return switch (this) {
            case RESERVE_INVENTORY -> Optional.of(CHARGE_PAYMENT);
            case CHARGE_PAYMENT -> Optional.of(CREATE_SHIPMENT);
            case CREATE_SHIPMENT -> Optional.empty();
        };
    }
}

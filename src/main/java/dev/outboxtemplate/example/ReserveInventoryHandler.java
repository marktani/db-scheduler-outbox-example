package dev.outboxtemplate.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.StepOutcome;
import dev.outboxtemplate.outbox.StepPayload;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Step 1: reserves inventory, demonstrating read-before-fail reconciliation on ambiguous 409
 * (already reserved after timeout -> Reconciled; out of stock -> immediate FatalAbort).
 */
@Component
public class ReserveInventoryHandler implements OrderStepHandler {

    private final FakeEcommerceApis apis;
    private final ObjectMapper objectMapper;

    public ReserveInventoryHandler(FakeEcommerceApis apis, ObjectMapper objectMapper) {
        this.apis = apis;
        this.objectMapper = objectMapper;
    }

    @Override
    public OrderStep step() {
        return OrderStep.RESERVE_INVENTORY;
    }

    @Override
    public StepOutcome execute(StepPayload payload) {
        Optional<OrderRepository.OrderData> parsed = OrderFulfillmentService.readOrderData(objectMapper, payload);
        if (parsed.isEmpty()) {
            return new StepOutcome.FatalAbort("CORRUPT_PAYLOAD", "Corrupt OrderData JSON for order=" + payload.aggregateId());
        }
        OrderRepository.OrderData order = parsed.get();
        try {
            apis.reserveInventory(payload.aggregateId(), order.sku(), payload.idempotencyKey());
            return new StepOutcome.Succeeded("INVENTORY_RESERVED", null);
        } catch (FakeEcommerceApis.InventoryRejectedException rejected) {
            return reconcileRejection(payload, order, rejected);
        } catch (Exception transientEx) {
            return new StepOutcome.RetryableFailure("INVENTORY_API_TRANSIENT", transientEx.getMessage());
        }
    }

    private StepOutcome reconcileRejection(
            StepPayload payload,
            OrderRepository.OrderData order,
            Exception rejected
    ) {
        boolean alreadyReserved;
        try {
            alreadyReserved = apis.isInventoryReserved(payload.aggregateId());
        } catch (Exception readEx) {
            return new StepOutcome.RetryableFailure("RESERVATION_LOOKUP_FAILED", "Reservation lookup failed: " + readEx.getMessage());
        }

        if (alreadyReserved) {
            return new StepOutcome.Reconciled("ALREADY_RESERVED", "Inventory already reserved for order=" + payload.aggregateId());
        }
        return new StepOutcome.FatalAbort("OUT_OF_STOCK", "OUT_OF_STOCK: sku=" + order.sku() + " (" + rejected.getMessage() + ")");
    }
}

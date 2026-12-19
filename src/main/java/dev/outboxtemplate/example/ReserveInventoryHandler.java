package dev.outboxtemplate.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.OutboxStep;
import dev.outboxtemplate.outbox.StepOutcome;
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
    public StepOutcome execute(OutboxStep step) {
        Optional<OrderRepository.OrderData> parsed = OrderFulfillmentService.readOrderData(objectMapper, step);
        if (parsed.isEmpty()) {
            return new StepOutcome.FatalAbort("CORRUPT_PAYLOAD", "Corrupt OrderData JSON for order=" + step.aggregateId());
        }
        OrderRepository.OrderData order = parsed.get();
        try {
            apis.reserveInventory(step.aggregateId(), order.sku(), step.idempotencyKey());
            return new StepOutcome.Succeeded("INVENTORY_RESERVED", null);
        } catch (FakeEcommerceApis.InventoryRejectedException rejected) {
            return reconcileRejection(step, order, rejected);
        } catch (Exception transientEx) {
            return new StepOutcome.RetryableFailure("INVENTORY_API_TRANSIENT", transientEx.getMessage());
        }
    }

    private StepOutcome reconcileRejection(
            OutboxStep step,
            OrderRepository.OrderData order,
            Exception rejected
    ) {
        boolean alreadyReserved;
        try {
            alreadyReserved = apis.isInventoryReserved(step.aggregateId());
        } catch (Exception readEx) {
            return new StepOutcome.RetryableFailure("RESERVATION_LOOKUP_FAILED", "Reservation lookup failed: " + readEx.getMessage());
        }

        if (alreadyReserved) {
            return new StepOutcome.Reconciled("ALREADY_RESERVED", "Inventory already reserved for order=" + step.aggregateId());
        }
        return new StepOutcome.FatalAbort("OUT_OF_STOCK", "OUT_OF_STOCK: sku=" + order.sku() + " (" + rejected.getMessage() + ")");
    }
}

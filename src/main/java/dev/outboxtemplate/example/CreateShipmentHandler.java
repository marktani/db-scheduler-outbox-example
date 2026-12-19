package dev.outboxtemplate.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.outboxtemplate.outbox.OutboxStep;
import dev.outboxtemplate.outbox.StepOutcome;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class CreateShipmentHandler implements OrderStepHandler {

    private final FakeEcommerceApis apis;
    private final ObjectMapper objectMapper;

    public CreateShipmentHandler(FakeEcommerceApis apis, ObjectMapper objectMapper) {
        this.apis = apis;
        this.objectMapper = objectMapper;
    }

    @Override
    public OrderStep step() {
        return OrderStep.CREATE_SHIPMENT;
    }

    @Override
    public StepOutcome execute(OutboxStep step) {
        Optional<OrderRepository.OrderData> parsed = OrderFulfillmentService.readOrderData(objectMapper, step);
        if (parsed.isEmpty()) {
            return new StepOutcome.FatalAbort("Corrupt OrderData JSON for order=" + step.aggregateId());
        }
        try {
            apis.createShipment(step.aggregateId(), parsed.get().sku(), step.idempotencyKey());
            return new StepOutcome.Succeeded();
        } catch (Exception ex) {
            return new StepOutcome.RetryableFailure(ex.getMessage());
        }
    }
}

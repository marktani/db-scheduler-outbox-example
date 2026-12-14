package dev.outboxtemplate.example;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Toy e-commerce API stubs (Inventory, Payment, Shipping, Notifications) with fault injection
 * for demonstrating retries, timeout reconciliation, fatal aborts, and DLQ redrive.
 */
@Component
public class FakeEcommerceApis {

    public static class InventoryRejectedException extends RuntimeException {
        public InventoryRejectedException(String message) {
            super(message);
        }
    }

    public static class TransientApiException extends RuntimeException {
        public TransientApiException(String message) {
            super(message);
        }
    }

    private final Map<String, AtomicInteger> stockBySku = new ConcurrentHashMap<>();
    private final Set<String> reservedOrderIds = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> inventoryTimeoutAfterReserve = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> inventoryCalls = new ConcurrentHashMap<>();

    private final Map<String, AtomicInteger> paymentFailuresRemaining = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> paymentCalls = new ConcurrentHashMap<>();

    private final List<String> dispatchedShipments = new CopyOnWriteArrayList<>();
    private final Set<String> shipmentIdempotencyKeys = ConcurrentHashMap.newKeySet();

    private final Map<String, AtomicInteger> receiptFailuresRemaining = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> receiptCalls = new ConcurrentHashMap<>();

    public void reset() {
        stockBySku.clear();
        reservedOrderIds.clear();
        inventoryTimeoutAfterReserve.clear();
        inventoryCalls.clear();
        paymentFailuresRemaining.clear();
        paymentCalls.clear();
        dispatchedShipments.clear();
        shipmentIdempotencyKeys.clear();
        receiptFailuresRemaining.clear();
        receiptCalls.clear();
    }

    public void seedStock(String sku, int units) {
        stockBySku.put(sku, new AtomicInteger(units));
    }

    public void timeoutInventoryAfterReserveNext(String orderId, int times) {
        inventoryTimeoutAfterReserve.put(orderId, new AtomicInteger(times));
    }

    public void failPaymentNext(String orderId, int times) {
        paymentFailuresRemaining.put(orderId, new AtomicInteger(times));
    }

    public void failReceiptNext(String orderId, int times) {
        receiptFailuresRemaining.put(orderId, new AtomicInteger(times));
    }

    public synchronized void reserveInventory(String orderId, String sku, String idempotencyKey) {
        inventoryCalls.computeIfAbsent(orderId, k -> new AtomicInteger()).incrementAndGet();

        if (reservedOrderIds.contains(orderId)) {
            throw new InventoryRejectedException("409 Reservation already exists for order=" + orderId);
        }

        AtomicInteger stock = stockBySku.get(sku);
        if (stock == null || stock.get() <= 0) {
            throw new InventoryRejectedException("409 SKU out of stock: " + sku);
        }

        stock.decrementAndGet();
        reservedOrderIds.add(orderId);

        AtomicInteger postCommitTimeouts = inventoryTimeoutAfterReserve.get(orderId);
        if (postCommitTimeouts != null && postCommitTimeouts.getAndDecrement() > 0) {
            throw new TransientApiException("HTTP read timeout AFTER inventory reserved for order=" + orderId);
        }
    }

    public synchronized boolean isInventoryReserved(String orderId) {
        return reservedOrderIds.contains(orderId);
    }

    public void chargePayment(String orderId, int amountCents, String idempotencyKey) {
        paymentCalls.computeIfAbsent(orderId, k -> new AtomicInteger()).incrementAndGet();
        AtomicInteger remaining = paymentFailuresRemaining.get(orderId);
        if (remaining != null && remaining.getAndDecrement() > 0) {
            throw new TransientApiException("503 Payment gateway temporarily unavailable for order=" + orderId);
        }
    }

    public void createShipment(String orderId, String sku, String idempotencyKey) {
        if (shipmentIdempotencyKeys.add(idempotencyKey)) {
            dispatchedShipments.add(orderId + ":" + sku);
        }
    }

    public void sendReceipt(String orderId, String idempotencyKey) {
        receiptCalls.computeIfAbsent(orderId, k -> new AtomicInteger()).incrementAndGet();
        AtomicInteger remaining = receiptFailuresRemaining.get(orderId);
        if (remaining != null && remaining.getAndDecrement() > 0) {
            throw new TransientApiException("503 Email provider unavailable for order=" + orderId);
        }
    }

    public int inventoryCallCount(String orderId) {
        return inventoryCalls.getOrDefault(orderId, new AtomicInteger(0)).get();
    }

    public int paymentCallCount(String orderId) {
        return paymentCalls.getOrDefault(orderId, new AtomicInteger(0)).get();
    }

    public int receiptCallCount(String orderId) {
        return receiptCalls.getOrDefault(orderId, new AtomicInteger(0)).get();
    }

    public List<String> dispatchedShipments() {
        return List.copyOf(dispatchedShipments);
    }
}

package org.knowm.xchange.hyperliquid.service;

import org.knowm.xchange.dto.Order;
import org.knowm.xchange.dto.account.OpenPosition;
import org.knowm.xchange.dto.account.OpenPositions;
import org.knowm.xchange.dto.trade.LimitOrder;
import org.knowm.xchange.dto.trade.MarketOrder;
import org.knowm.xchange.dto.trade.OpenOrders;
import org.knowm.xchange.dto.trade.UserTrades;
import org.knowm.xchange.exceptions.ExchangeException;
import org.knowm.xchange.exceptions.NotAvailableFromExchangeException;
import org.knowm.xchange.exceptions.NotYetImplementedForExchangeException;
import org.knowm.xchange.hyperliquid.HyperliquidAdapters;
import org.knowm.xchange.hyperliquid.HyperliquidExchange;
import org.knowm.xchange.hyperliquid.dto.HyperliquidResponse;
import org.knowm.xchange.hyperliquid.dto.account.HyperliquidClearinghouseState;
import org.knowm.xchange.hyperliquid.dto.trade.Fill;
import org.knowm.xchange.hyperliquid.dto.trade.HyperliquidTradeParams;
import org.knowm.xchange.hyperliquid.dto.trade.PlaceOrderResponse;
import org.knowm.xchange.hyperliquid.dto.trade.TimeInForce;
import org.knowm.xchange.service.trade.TradeService;
import org.knowm.xchange.service.trade.params.CancelOrderByIdParams;
import org.knowm.xchange.service.trade.params.CancelOrderByInstrument;
import org.knowm.xchange.service.trade.params.CancelOrderParams;
import org.knowm.xchange.service.trade.params.TradeHistoryParams;
import org.knowm.xchange.service.trade.params.orders.ClientOrderIdQueryParamInstrument;
import org.knowm.xchange.service.trade.params.orders.OpenOrdersParams;
import org.knowm.xchange.service.trade.params.orders.OrderQueryParamInstrument;
import org.knowm.xchange.service.trade.params.orders.OrderQueryParams;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Hyperliquid trade service implementation
 * Based on DeribitTradeService pattern
 */
public class HyperliquidTradeService extends HyperliquidTradeServiceRaw implements TradeService {

    public HyperliquidTradeService(HyperliquidExchange exchange) {
        super(exchange);
    }

    @Override
    public OpenOrders getOpenOrders() throws IOException {
        List<org.knowm.xchange.hyperliquid.dto.trade.Order> rawResponse = getOpenOrdersRaw();
        return HyperliquidAdapters.adaptOpenOrders(rawResponse, metadataLoader);

    }

    @Override
    public OpenOrders getOpenOrders(OpenOrdersParams params) throws IOException {
        // For now, ignore params and use basic implementation
        return getOpenOrders();
    }

    @Override
    public OpenOrdersParams createOpenOrdersParams() {
        throw new NotYetImplementedForExchangeException("createOpenOrdersParams not yet implemented");
    }

    @Override
    public String placeMarketOrder(MarketOrder marketOrder) throws IOException {
        throw new NotYetImplementedForExchangeException("placeMarketOrder not yet implemented");
    }

    @Override
    public String placeLimitOrder(LimitOrder limitOrder) throws IOException {
        // Extract parameters from XChange LimitOrder
        String coin = HyperliquidAdapters.adaptInstrumentToCoin(limitOrder.getInstrument(), metadataLoader);
        boolean isBuy = limitOrder.getType() == Order.OrderType.BID ||
                        limitOrder.getType() == Order.OrderType.EXIT_ASK;
        BigDecimal size = limitOrder.getOriginalAmount();
        BigDecimal limitPrice = limitOrder.getLimitPrice();
        String userRef = limitOrder.getUserReference();
        boolean reduceOnly = limitOrder.getType() == Order.OrderType.EXIT_BID ||
                             limitOrder.getType() == Order.OrderType.EXIT_ASK;

        // Create order type structure (default to GTC limit order)
        java.util.Map<String, Object> limitType = new java.util.LinkedHashMap<>();
        if (limitOrder.getOrderFlags().contains(org.knowm.xchange.hyperliquid.dto.trade.TimeInForce.Alo)) {
            limitType.put("tif", "Alo");
        } else if (limitOrder.getOrderFlags().contains(TimeInForce.Ioc)) {
            limitType.put("tif", "Ioc");
        } else {
            limitType.put("tif", "Gtc");
        }
        java.util.Map<String, Object> orderType = new java.util.LinkedHashMap<>();
        orderType.put("limit", limitType);

        // Place the order using raw API (calls the new signature with proper signing)
        PlaceOrderResponse rawResponse = placeOrderRaw(coin, isBuy, size, limitPrice, orderType, reduceOnly, HyperliquidAdapters.adaptUserReferenceToCoid(userRef), null);

        // TODO: Parse response and extract order ID
        // For now, return a placeholder - in a full implementation we would parse the JSON response
        // and extract the order ID or handle errors appropriately

        // Check if response indicates success and extract order ID
        if (rawResponse == null) {
            throw new IOException("Failed to place limit order - no response received");
        }
        if (rawResponse.isSuccess()) {
            PlaceOrderResponse.OrderResponseData orderData = rawResponse.getOrderResponseData();
            if (orderData == null || orderData.getData() == null ||
                    orderData.getData().getStatuses() == null ||
                    orderData.getData().getStatuses().isEmpty() ||
                    orderData.getData().getStatuses().get(0) == null) {
                throw new IOException("Order placement failed: invalid response structure");
            }

            PlaceOrderResponse.OrderStatus status = orderData.getData().getStatuses().get(0);
            Long orderId = status.getOrderId();

            if (orderId != null) {
                return orderId.toString();
            } else if (status.hasError()) {
                String error = status.getError();
                if (error.trim().isEmpty()) {
                    throw new IOException("Order placement failed: invalid error response");
                }
                throw exchangeFailure("Order placement failed: ", error);
            } else {
                throw new IOException("Order placement failed: no order ID returned");
            }
        }
        if (rawResponse.isError()) {
            String error = rawResponse.getErrorMessage();
            if (error == null || error.trim().isEmpty()) {
                throw new IOException("Order placement failed: invalid error response");
            }
            throw exchangeFailure("Order placement failed: ", error);
        }
        throw new IOException("Order placement failed: invalid response structure");
    }

    @Override
    public String changeOrder(LimitOrder limitOrder) throws IOException {
        // Extract order ID - must be present to modify an order
        String orderId = limitOrder.getId();
        if (orderId == null || orderId.isEmpty()) {
            throw new IOException("Order ID is required to modify an order");
        }

        // Extract parameters from XChange LimitOrder
        String coin = HyperliquidAdapters.adaptInstrumentToCoin(limitOrder.getInstrument(), metadataLoader);
        boolean isBuy = limitOrder.getType() == Order.OrderType.BID ||
                limitOrder.getType() == Order.OrderType.EXIT_ASK;
        BigDecimal size = limitOrder.getOriginalAmount();
        BigDecimal limitPrice = limitOrder.getLimitPrice();
        String userRef = limitOrder.getUserReference();
        boolean reduceOnly = limitOrder.getType() == Order.OrderType.EXIT_BID ||
                limitOrder.getType() == Order.OrderType.EXIT_ASK;

        // Preserve protections when modifying an order, just as for initial placement.
        java.util.Map<String, Object> limitType = new java.util.LinkedHashMap<>();
        limitType.put("tif", limitOrder.getOrderFlags().contains(TimeInForce.Alo) ? "Alo"
                : limitOrder.getOrderFlags().contains(TimeInForce.Ioc) ? "Ioc" : "Gtc");
        java.util.Map<String, Object> orderType = new java.util.LinkedHashMap<>();
        orderType.put("limit", limitType);

        // Determine if orderId is a numeric order ID or a client order ID
        Object oid;
        try {
            // Try to parse as Long (numeric order ID)
            oid = Long.parseLong(orderId);
        } catch (NumberFormatException e) {
            // If not numeric, treat as client order ID (hexadecimal string)
            oid = HyperliquidAdapters.adaptUserReferenceToCoid(orderId);

        }

        Object queryId = oid instanceof org.knowm.xchange.hyperliquid.dto.Cloid
                ? ((org.knowm.xchange.hyperliquid.dto.Cloid) oid).toRaw() : oid;
        org.knowm.xchange.hyperliquid.dto.trade.OrderResponse current = getOrderByOidRaw(queryId);
        if (current == null || !current.isOrderFound() || current.getOrderDetails() == null) {
            throw new IOException("Cannot modify an unresolved Hyperliquid order");
        }
        org.knowm.xchange.hyperliquid.dto.trade.Order owned = current.getOrderDetails();
        if (!coin.equals(metadataLoader.getWireCoin(owned.getCoin()))
                || (queryId instanceof Long && !queryId.toString().equals(owned.getOid()))
                || (!(queryId instanceof Long) && !Objects.equals(queryId, owned.getCloid()))) {
            throw new IOException("Hyperliquid order modification identity mismatch");
        }

        // Modify only the verified instrument; never move a foreign order into this namespace.
        PlaceOrderResponse rawResponse = modifyOrderRaw(
                oid,
                coin,
                isBuy,
                size,
                limitPrice,
                orderType,
                reduceOnly,
                HyperliquidAdapters.adaptUserReferenceToCoid(userRef)
        );


        // Check if response indicates success and extract order ID
        if (rawResponse == null) {
            throw new IOException("Failed to modify order - no response received");
        }
        if (rawResponse.isSuccess()) {
            PlaceOrderResponse.OrderResponseData orderData = rawResponse.getOrderResponseData();
            if (orderData == null || orderData.getData() == null ||
                    orderData.getData().getStatuses() == null ||
                    orderData.getData().getStatuses().isEmpty() ||
                    orderData.getData().getStatuses().get(0) == null) {
                throw new IOException("Order modification failed: invalid response structure");
            }

            PlaceOrderResponse.OrderStatus status = orderData.getData().getStatuses().get(0);
            Long newOrderId = status.getOrderId();

            if (newOrderId != null) {
                return newOrderId.toString();
            } else if (status.hasError()) {
                String error = status.getError();
                if (error.trim().isEmpty()) {
                    throw new IOException("Order modification failed: invalid error response");
                }
                throw exchangeFailure("Order modification failed: ", error);
            } else {
                throw new IOException("Order modification failed: no order ID returned");
            }
        }
        if (rawResponse.isError()) {
            String error = rawResponse.getErrorMessage();
            if (error == null || error.trim().isEmpty()) {
                throw new IOException("Order modification failed: invalid error response");
            }
            throw exchangeFailure("Order modification failed: ", error);
        }
        throw new IOException("Order modification failed: invalid response structure");
    }

    private ExchangeException exchangeFailure(String prefix, String message) {
        return HyperliquidAdapters.adaptError(prefix, message);
    }

    @Override
    public boolean cancelOrder(String orderId) throws IOException {
        if (orderId == null || orderId.isEmpty()) {
            throw new IllegalArgumentException("Order ID is required for cancellation");
        }
        Object queryId = orderId.matches("\\d+") ? Long.valueOf(orderId)
                : HyperliquidAdapters.adaptUserReferenceToCoid(orderId).toRaw();
        org.knowm.xchange.hyperliquid.dto.trade.OrderResponse response = getOrderByOidRaw(queryId);
        if (response == null) {
            throw new IOException("Missing Hyperliquid order status response");
        }
        if ("unknownOid".equals(response.getStatus())) {
            return false;
        }
        org.knowm.xchange.hyperliquid.dto.trade.Order owned = response.getOrderDetails();
        if (!response.isOrderFound() || owned == null
                || response.getOrderStatus() == null || response.getOrderStatus().trim().isEmpty()) {
            throw new IOException("Invalid Hyperliquid order status response");
        }
        // Resolve ownership before a nonce or signature is produced. OIDs alone are not a scope.
        String wireCoin = metadataLoader.getWireCoin(owned.getCoin());
        if (queryId instanceof Long && !orderId.equals(owned.getOid())) {
            throw new IOException("Hyperliquid order status ID mismatch");
        }
        if (!(queryId instanceof Long) && !Objects.equals(queryId, owned.getCloid())) {
            throw new IOException("Hyperliquid order status client ID mismatch");
        }
        return cancelOrder(orderId, wireCoin);
    }

    private boolean cancelOrder(String orderId, String symbol) throws IOException {
        return cancelOrder(orderId, symbol, false);
    }

    private boolean cancelOrder(String orderId, String symbol, boolean fast) throws IOException {
        HyperliquidResponse response;
        if (orderId.matches("\\d+")) {
            response = fast
                    ? super.cancel(symbol, orderId, true, HyperliquidTradeParams.OrderKind.NON_TRIGGER)
                    : cancelOrderRaw(symbol, orderId);
        } else {
            response = fast
                    ? super.cancelByCloid(symbol, orderId, true, HyperliquidTradeParams.OrderKind.NON_TRIGGER)
                    : cancelOrderByCloidRaw(symbol, orderId);
        }
        if (response == null) {
            throw new IOException("Order cancellation failed: no response received");
        }
        if ("err".equals(response.getStatus())) {
            if (!(response.getResult() instanceof String) ||
                    ((String) response.getResult()).trim().isEmpty()) {
                throw new IOException("Order cancellation failed: invalid error response");
            }
            throw exchangeFailure("Order cancellation failed: ", (String) response.getResult());
        }
        if (!"ok".equals(response.getStatus()) || !(response.getResult() instanceof Map)) {
            throw new IOException("Order cancellation failed: invalid response structure");
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> resultMap = (Map<String, Object>) response.getResult();
        String type = (String) resultMap.get("type");
        if (!"cancel".equals(type)) {
            throw new IOException("Unexpected response type: " + type);
        }

        Object data = resultMap.get("data");
        if (!(data instanceof Map)) {
            throw new IOException("Order cancellation failed: invalid response structure");
        }
        Object statuses = ((Map<?, ?>) data).get("statuses");
        if (!(statuses instanceof List) || ((List<?>) statuses).isEmpty()) {
            throw new IOException("Order cancellation failed: invalid response structure");
        }

        Object status = ((List<?>) statuses).get(0);
        if ("success".equals(status)) {
            return true;
        }
        String statusError = cancellationStatusError(status);
        if (statusError != null) {
            throw exchangeFailure("Order cancellation failed: ", statusError);
        }
        throw new IOException("Order cancellation failed: invalid response structure");
    }

    private String cancellationStatusError(Object status) {
        Object error = status instanceof Map ? ((Map<?, ?>) status).get("error") : status;
        return error instanceof String && !((String) error).trim().isEmpty()
                ? (String) error
                : null;
    }

    protected HyperliquidResponse cancelOrderRaw(String symbol, String orderId) throws IOException {
        return super.cancel(symbol, orderId);
    }

    protected HyperliquidResponse cancelOrderByCloidRaw(String symbol, String orderId)
            throws IOException {
        return super.cancelByCloid(symbol, orderId);
    }

    @Override
    public boolean cancelOrder(CancelOrderParams params) throws IOException {
        if (!(params instanceof CancelOrderByIdParams) || !(params instanceof CancelOrderByInstrument)) {
            throw new IOException("CancelOrderParams must implement CancelOrderByIdParams and CancelOrderByInstrument interface.");
        }

        String id = ((CancelOrderByIdParams) params).getOrderId();
        String instrumentId = HyperliquidAdapters.adaptInstrumentToCoin(
                ((CancelOrderByInstrument) params).getInstrument(), metadataLoader);
        boolean fast = params instanceof HyperliquidTradeParams.HyperliquidCancelOrderParams
                && ((HyperliquidTradeParams.HyperliquidCancelOrderParams) params).isFast();

        // Native parameterized cancellation retains its no-lookup path. Builder OIDs and
        // Cloids must resolve to the requested selected instrument before signing.
        if (!metadataLoader.getDex().isEmpty()) {
            if (id == null || id.isEmpty()) {
                throw new IllegalArgumentException("Order ID is required for cancellation");
            }
            Object queryId = id.matches("\\d+") ? Long.valueOf(id)
                    : HyperliquidAdapters.adaptUserReferenceToCoid(id).toRaw();
            org.knowm.xchange.hyperliquid.dto.trade.OrderResponse response = getOrderByOidRaw(queryId);
            if (response == null) {
                throw new IOException("Missing Hyperliquid order status response");
            }
            if ("unknownOid".equals(response.getStatus())) {
                return false;
            }
            if (!response.isOrderFound() || response.getOrderDetails() == null
                    || response.getOrderStatus() == null || response.getOrderStatus().trim().isEmpty()) {
                throw new IOException("Invalid Hyperliquid order status response");
            }
            org.knowm.xchange.hyperliquid.dto.trade.Order owned = response.getOrderDetails();
            if (!instrumentId.equals(owned.getCoin())
                    || (queryId instanceof Long ? !queryId.toString().equals(owned.getOid())
                    : !Objects.equals(queryId, owned.getCloid()))) {
                throw new IOException("Hyperliquid order cancellation identity mismatch");
            }
        }

        return cancelOrder(id, instrumentId, fast);
    }

    @Override
    public UserTrades getTradeHistory(TradeHistoryParams params) throws IOException {
        throw new NotYetImplementedForExchangeException("getTradeHistory not yet implemented");
    }

    @Override
    public TradeHistoryParams createTradeHistoryParams() {
        throw new NotYetImplementedForExchangeException("createTradeHistoryParams not yet implemented");
    }

    @Override
    public OpenPositions getOpenPositions() throws IOException {
        HyperliquidClearinghouseState state = getClearinghouseState();
        Collection<OpenPosition> positions = HyperliquidAdapters.adaptOpenPositions(state, metadataLoader);
        return new OpenPositions(new ArrayList<>(positions));
    }

    @Override
    public Collection<Order> getOrder(OrderQueryParams... orderQueryParams) throws IOException {
        ArrayList<Order> orders = new ArrayList<>();
        for (OrderQueryParams query : orderQueryParams) {
            org.knowm.xchange.instrument.Instrument instrument;
            Object queryId;
            if (query instanceof ClientOrderIdQueryParamInstrument) {
                instrument = ((ClientOrderIdQueryParamInstrument) query).getInstrument();
                queryId = HyperliquidAdapters.adaptUserReferenceToCoid(query.getOrderId()).toRaw();
            } else if (query instanceof OrderQueryParamInstrument) {
                instrument = ((OrderQueryParamInstrument) query).getInstrument();
                queryId = Long.valueOf(query.getOrderId());
            } else {
                throw new IllegalArgumentException("Hyperliquid order query requires an instrument");
            }
            String expectedCoin = HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
            org.knowm.xchange.hyperliquid.dto.trade.OrderResponse response = getOrderByOidRaw(queryId);
            if (response == null) {
                throw new IOException("Missing Hyperliquid order status response");
            }
            if ("unknownOid".equals(response.getStatus())) {
                continue;
            }
            org.knowm.xchange.hyperliquid.dto.trade.Order raw = response.getOrderDetails();
            if (!response.isOrderFound() || raw == null
                    || response.getOrderStatus() == null || response.getOrderStatus().trim().isEmpty()) {
                throw new IOException("Invalid Hyperliquid order status response");
            }
            if (!expectedCoin.equals(raw.getCoin())) {
                throw new IOException("Hyperliquid order status differs from requested instrument");
            }
            if (queryId instanceof Long ? !query.getOrderId().equals(raw.getOid())
                    : !Objects.equals(queryId, raw.getCloid())) {
                throw new IOException("Hyperliquid order status ID mismatch");
            }
            Order order = HyperliquidAdapters.adaptOrder(raw, metadataLoader);
            order.setOrderStatus(HyperliquidAdapters.adaptOrderStatus(response.getOrderStatus()));
            if (order.getCumulativeAmount().signum() != 0) {
                // Account-wide fills cannot be joined by OID alone across DEX namespaces.
                Map<String, Fill> selectedFills = new LinkedHashMap<>();
                for (Fill fill : getFillsByTime(order.getTimestamp().getTime(), new Date().getTime())) {
                    if (fill != null && expectedCoin.equals(fill.getCoin())
                            && Objects.equals(order.getId(), String.valueOf(fill.getOrderId()))) {
                        if (fill.getTradeId() == null) {
                            throw new IOException("Missing Hyperliquid fill trade ID");
                        }
                        selectedFills.putIfAbsent(fill.getTradeId().toString(), fill);
                    }
                }
                BigDecimal totalSize = BigDecimal.ZERO;
                BigDecimal totalValue = BigDecimal.ZERO;
                for (Fill fill : selectedFills.values()) {
                    totalSize = totalSize.add(fill.getSizeAsBigDecimal());
                    totalValue = totalValue.add(fill.getPriceAsBigDecimal().multiply(fill.getSizeAsBigDecimal()));
                }
                // A bounded history can be incomplete. Never erase the status snapshot's fill quantity.
                if (totalSize.signum() > 0 && totalSize.compareTo(order.getCumulativeAmount()) == 0) {
                    order.setAveragePrice(totalValue.divide(totalSize, 8, java.math.RoundingMode.HALF_UP));
                }
            }
            orders.add(order);
        }
        return orders;
    }


    @Override
    public Class[] getRequiredCancelOrderParamClasses() {
        throw new NotYetImplementedForExchangeException("getRequiredCancelOrderParamClasses not yet implemented");
    }
}
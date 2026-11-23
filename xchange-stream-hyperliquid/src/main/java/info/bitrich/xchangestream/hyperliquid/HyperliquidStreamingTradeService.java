package info.bitrich.xchangestream.hyperliquid;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import info.bitrich.xchangestream.core.StreamingTradeService;
import info.bitrich.xchangestream.hyperliquid.dto.HyperliquidPostMessage;
import info.bitrich.xchangestream.service.netty.StreamingObjectMapperHelper;
import info.bitrich.xchangestream.service.exception.NotConnectedException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.knowm.xchange.hyperliquid.dto.HyperliquidResponse;
import org.knowm.xchange.hyperliquid.dto.trade.HyperliquidTradeParams.HyperliquidCancelOrderParams;
import org.knowm.xchange.hyperliquid.dto.trade.PlaceOrderResponse;
import org.knowm.xchange.hyperliquid.service.HyperliquidTradeServiceRaw;
import java.util.concurrent.Callable;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.Observable;
import org.knowm.xchange.dto.Order;
import org.knowm.xchange.dto.trade.LimitOrder;
import org.knowm.xchange.dto.trade.UserTrade;
import org.knowm.xchange.exceptions.ExchangeException;
import org.knowm.xchange.hyperliquid.HyperliquidAdapters;
import org.knowm.xchange.hyperliquid.HyperliquidAuthenticated;
import org.knowm.xchange.hyperliquid.HyperliquidInfo;
import org.knowm.xchange.hyperliquid.dto.Cloid;
import org.knowm.xchange.hyperliquid.dto.trade.TimeInForce;
import org.knowm.xchange.hyperliquid.service.HyperliquidAuth;
import org.knowm.xchange.instrument.Instrument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import si.mazi.rescu.SynchronizedValueFactory;
import org.knowm.xchange.utils.nonce.AtomicLongIncrementalTime2014NonceFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Hyperliquid WebSocket-based trade service
 *
 * Implements order placement and order update streaming via WebSocket POST requests
 * following the Hyperliquid API specification:
 * https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/post-requests
 */
public class HyperliquidStreamingTradeService implements StreamingTradeService {

    private static final Logger LOG = LoggerFactory.getLogger(HyperliquidStreamingTradeService.class);

    private final HyperliquidStreamingService service;
    private final HyperliquidAuth hyperliquidAuth;
    private final HyperliquidInfo hyperliquidInfo;
    private final int responseTimeout;
    private final ObjectMapper mapper = StreamingObjectMapperHelper.getObjectMapper();
    // Keep every signed-request field without changing shared subscriptions or legacy placement.
    private final ObjectMapper actionMapper = mapper.copy()
            .setSerializationInclusion(JsonInclude.Include.ALWAYS);
    private final SynchronizedValueFactory<Long> requestIdFactory =
            new AtomicLongIncrementalTime2014NonceFactory();

    // Shared metadata loader for coin name to asset index mapping
    private final org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader metadataLoader;

    // Channel name for user order updates
    private static final String USER_EVENTS = "userEvents";
    private static final String USER_ORDERS = "orderUpdates";
    // Channel name for user fills
    private static final String USER_FILLS = "userFills";

    public HyperliquidStreamingTradeService(
            HyperliquidStreamingService service,
            HyperliquidAuth hyperliquidAuth,
            org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader metadataLoader) {
        this(service, hyperliquidAuth, metadataLoader, null, 5000);
    }

    HyperliquidStreamingTradeService(
            HyperliquidStreamingService service,
            HyperliquidAuth hyperliquidAuth,
            org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader metadataLoader,
            int responseTimeout) {
        this(service, hyperliquidAuth, metadataLoader, null, responseTimeout);
    }

    public HyperliquidStreamingTradeService(
            HyperliquidStreamingService service,
            HyperliquidAuth hyperliquidAuth,
            org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader metadataLoader,
            HyperliquidInfo hyperliquidInfo) {
        this(service, hyperliquidAuth, metadataLoader, hyperliquidInfo, 5000);
    }

    HyperliquidStreamingTradeService(
            HyperliquidStreamingService service,
            HyperliquidAuth hyperliquidAuth,
            org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader metadataLoader,
            HyperliquidInfo hyperliquidInfo,
            int responseTimeout) {
        this.service = service;
        this.hyperliquidAuth = hyperliquidAuth;
        this.metadataLoader = metadataLoader;
        this.hyperliquidInfo = hyperliquidInfo;
        this.responseTimeout = responseTimeout;
    }

    /**
     * Place a limit order via WebSocket POST request
     *
     * @param limitOrder The limit order to place
     * @return The order ID assigned by the exchange
     * @throws Exception if the order placement fails
     */
    @Override
    public String placeLimitOrder(LimitOrder limitOrder) throws Exception {
        // Convert XChange instrument to Hyperliquid coin symbol
        String coin = HyperliquidAdapters.adaptInstrumentToCoin(limitOrder.getInstrument(), metadataLoader);
        if (!metadataLoader.getDex().isEmpty()) {
            if (hyperliquidInfo == null) {
                throw new IOException("Unresolved Hyperliquid account abstraction; builder order placement is disabled");
            }
            String owner = hyperliquidAuth.getVaultAddress() != null
                    ? hyperliquidAuth.getVaultAddress() : hyperliquidAuth.getWalletAddress();
            if (owner == null || owner.isEmpty()) {
                throw new IOException("Wallet address not configured");
            }
            Map<String, Object> modeRequest = new LinkedHashMap<>();
            modeRequest.put("type", "userAbstraction");
            modeRequest.put("user", owner);
            if (!"disabled".equals(hyperliquidInfo.queryPublic("application/json", modeRequest))) {
                throw new IOException("Unsupported or unresolved Hyperliquid account abstraction; builder order placement is disabled");
            }
        }

        // Determine if buy or sell
        boolean isBuy = limitOrder.getType() == Order.OrderType.BID ||
                       limitOrder.getType() == Order.OrderType.EXIT_ASK;

        // Get order parameters
        BigDecimal size = limitOrder.getOriginalAmount();
        BigDecimal limitPx = limitOrder.getLimitPrice();
        boolean reduceOnly = limitOrder.getType() == Order.OrderType.EXIT_BID ||
                             limitOrder.getType() == Order.OrderType.EXIT_ASK;

        // Convert user reference to Cloid if provided
        Cloid cloid = null;
        String userRef = limitOrder.getUserReference();

        Map<String, Object> orderType;
        // Use HyperliquidAdapters for common order placement logic
        if (limitOrder.getOrderFlags().contains(org.knowm.xchange.hyperliquid.dto.trade.TimeInForce.Alo)) {
            orderType = HyperliquidAdapters.createOrderType("alo");
        } else if (limitOrder.getOrderFlags().contains(TimeInForce.Ioc)) {
             orderType = HyperliquidAdapters.createOrderType("ioc");
        } else {
             orderType = HyperliquidAdapters.createOrderType("gtc");
        }


        Map<String, Object> orderWire = HyperliquidAdapters.createOrderWire(
                getAssetIndex(coin),
                isBuy,
                limitPx,
                size,
                reduceOnly,
                orderType,
                HyperliquidAdapters.adaptUserReferenceToCoid(userRef),
                metadataLoader.getSzDecimals(coin)
        );

        Map<String, Object> action = HyperliquidAdapters.createOrderAction(
                Arrays.asList(orderWire),
                null // no builder
        );

        Map<String, Object> payload = hyperliquidAuth.createSignedActionRequest(action, null);

        // WebSocket correlation IDs are independent from signed-action nonces.
        Long id = requestIdFactory.createValue();
        HyperliquidPostMessage.Request request =
                new HyperliquidPostMessage.Request("action", payload);
        HyperliquidPostMessage message =
                new HyperliquidPostMessage("post", id, request);

        LOG.debug("Placing limit order via WebSocket: {} {} {} @ {}",
                isBuy ? "BUY" : "SELL", size, coin, limitPx);

        // A lost acknowledgement is not an exchange rejection. Observe disconnect before
        // sending and reuse the raw-action reconciliation contract; never replay the action.
        Object nonce = payload.get("nonce");
        Observable<JsonNode> disconnected = service.subscribeDisconnect().take(1)
                .flatMap(ignored -> Observable.error(new IOException("Socket disconnected")));
        @NonNull JsonNode response = Observable.ambArray(disconnected,
                service.subscribeSingle(id, mapper.writeValueAsString(message)))
                .take(1)
                .timeout(responseTimeout, MILLISECONDS)
                .onErrorResumeNext(error -> Observable.error(error instanceof NotConnectedException
                        ? error : unknownActionOutcome(id, nonce, error)))
                .blockingSingle();

        // Validate the complete single-action acknowledgement before either success or
        // deterministic rejection can change caller-visible state.
        JsonNode validated;
        try {
            validated = actionPayload(response, "order", id, nonce);
        } catch (ExchangeException rejection) {
            String explicitError = explicitMutationError(response);
            ExchangeException failure = explicitError == null
                    ? rejection : orderPlacementFailure(explicitError);
            if (failure.getClass() != ExchangeException.class) {
                limitOrder.setOrderStatus(Order.OrderStatus.REJECTED);
            }
            throw failure;
        }
        JsonNode status = validated.path("response").path("data").path("statuses").get(0);
        boolean resting = status.has("resting");
        String orderId = status.path(resting ? "resting" : "filled").path("oid").asText();
        LOG.info(resting ? "Order placed successfully: {}" : "Order immediately filled: {}", orderId);
        return orderId;
    }

    /**
     * Send one cancellation over the existing connected socket, returning the native acknowledgement.
     * This is NOT the generic cancelOrder order-state API. Each subscription sends one action.
     * An IOException containing "outcome unknown" requires reconciliation, not automatic retry.
     */
    public Observable<HyperliquidResponse<Map<String, Object>>> cancelOrderAction(
            HyperliquidCancelOrderParams params) {
        return cancelOrderAction(params, null);
    }

    /** Same as cancelOrderAction(params), with the existing signed-request expiry field. */
    public Observable<HyperliquidResponse<Map<String, Object>>> cancelOrderAction(
            HyperliquidCancelOrderParams params, Long expiresAfter) {
        return postAction(() -> HyperliquidTradeServiceRaw.createCancelAction(
                getAssetIndex(HyperliquidAdapters.adaptInstrumentToCoin(params.getInstrument(), metadataLoader)), params.getOrderId(),
                !params.getOrderId().matches("\\d+"), params.fastRequested, params.orderKind),
                expiresAfter, "cancel")
                .map(payload -> mapper.convertValue(payload,
                        new TypeReference<HyperliquidResponse<Map<String, Object>>>() {}));
    }

    /**
     * Native single-order modification, not cancel/new. Preserves supplied order protections.
     * Returns an action acknowledgement, never a fabricated terminal Order. Each subscription sends
     * one action; reconcile an unknown outcome before considering another mutation.
     */
    public Observable<PlaceOrderResponse> modifyOrderAction(
            Object orderId, String name, boolean isBuy, double sz, double limitPx,
            Map<String, Object> orderType, boolean reduceOnly, Cloid cloid) {
        return modifyOrderAction(orderId, name, isBuy, sz, limitPx, orderType, reduceOnly, cloid, null);
    }

    /** Same modification with the existing signed-request expiry field. */
    public Observable<PlaceOrderResponse> modifyOrderAction(
            Object orderId, String name, boolean isBuy, double sz, double limitPx,
            Map<String, Object> orderType, boolean reduceOnly, Cloid cloid, Long expiresAfter) {
        return postAction(() -> {
            if (!metadataLoader.getDex().isEmpty()) {
                if (hyperliquidInfo == null) {
                    throw new IOException("Unresolved Hyperliquid account abstraction; builder order modification is disabled");
                }
                String owner = hyperliquidAuth.getVaultAddress() != null
                        ? hyperliquidAuth.getVaultAddress() : hyperliquidAuth.getWalletAddress();
                if (owner == null || owner.isEmpty()) {
                    throw new IOException("Wallet address not configured");
                }
                Map<String, Object> modeRequest = new LinkedHashMap<>();
                modeRequest.put("type", "userAbstraction");
                modeRequest.put("user", owner);
                if (!"disabled".equals(hyperliquidInfo.queryPublic("application/json", modeRequest))) {
                    throw new IOException("Unsupported or unresolved Hyperliquid account abstraction; builder order modification is disabled");
                }
            }
            return HyperliquidTradeServiceRaw.createModifyAction(
                    orderId, getAssetIndex(name), isBuy, BigDecimal.valueOf(sz),
                    BigDecimal.valueOf(limitPx), orderType, reduceOnly, cloid,
                    metadataLoader.getSzDecimals(name));
        }, expiresAfter, "order")
                .map(payload -> mapper.treeToValue(payload, PlaceOrderResponse.class));
    }

    private Observable<JsonNode> postAction(
            Callable<Map<String, Object>> buildAction, Long expiresAfter, String responseType) {
        return Observable.defer(() -> {
            // Fail before metadata/signing when already disconnected. Never choose another route.
            if (!service.isSocketOpen()) {
                return Observable.error(new NotConnectedException());
            }
            Map<String, Object> action = buildAction.call();
            if (!metadataLoader.getDex().isEmpty()) {
                // A selected asset alone does not establish ownership of the referenced order.
                // Resolve against the owner-wide status endpoint before issuing any nonce.
                if (hyperliquidInfo == null) {
                    throw new IOException("Unresolved Hyperliquid builder order ownership");
                }
                String owner = hyperliquidAuth.getVaultAddress() != null
                        ? hyperliquidAuth.getVaultAddress() : hyperliquidAuth.getWalletAddress();
                if (owner == null || owner.isEmpty()) {
                    throw new IOException("Wallet address not configured");
                }
                JsonNode wire = mapper.valueToTree(action);
                String actionType = wire.path("type").asText();
                JsonNode requestedId;
                JsonNode requestedAsset;
                if ("modify".equals(actionType)) {
                    requestedId = wire.path("oid");
                    requestedAsset = wire.path("order").path("a");
                } else if ("cancel".equals(actionType) || "cancelByCloid".equals(actionType)) {
                    boolean byCloid = "cancelByCloid".equals(actionType);
                    JsonNode cancellation = wire.path("cancels").path(0);
                    requestedId = cancellation.path(byCloid ? "cloid" : "o");
                    requestedAsset = cancellation.path(byCloid ? "asset" : "a");
                } else {
                    throw new IOException("Unsupported Hyperliquid builder ownership action");
                }
                boolean byCloid = requestedId.isTextual() && requestedId.asText().startsWith("0x");
                Object lookupId;
                if (byCloid) {
                    lookupId = Cloid.fromStr(requestedId.asText()).toRaw();
                } else if ((requestedId.isIntegralNumber() && requestedId.canConvertToLong())
                        || (requestedId.isTextual() && requestedId.asText().matches("\\d+"))) {
                    long oid = Long.parseLong(requestedId.asText());
                    if (oid < 0) {
                        throw new IOException("Invalid Hyperliquid order identity");
                    }
                    lookupId = oid;
                } else {
                    throw new IOException("Invalid Hyperliquid order identity");
                }
                Map<String, Object> statusRequest = new LinkedHashMap<>();
                statusRequest.put("type", "orderStatus");
                statusRequest.put("user", owner);
                statusRequest.put("oid", lookupId);
                JsonNode status = mapper.valueToTree(
                        hyperliquidInfo.queryPublic("application/json", statusRequest));
                JsonNode ownedOrder = status.path("order").path("order");
                JsonNode ownedId = ownedOrder.path("oid");
                JsonNode ownedCoin = ownedOrder.path("coin");
                if (!"order".equals(status.path("status").asText())
                        || !ownedCoin.isTextual() || !ownedId.isIntegralNumber()
                        || !ownedId.canConvertToLong() || ownedId.asLong() < 0
                        || !requestedAsset.isIntegralNumber() || !requestedAsset.canConvertToInt()
                        || (byCloid ? !lookupId.equals(ownedOrder.path("cloid").asText())
                                : ((Long) lookupId).longValue() != ownedId.asLong())) {
                    throw new IOException("Unresolved or mismatched Hyperliquid builder order ownership");
                }
                String ownedWireCoin = metadataLoader.getWireCoin(ownedCoin.asText());
                if (!ownedWireCoin.equals(ownedCoin.asText())
                        || metadataLoader.getAssetIndex(ownedWireCoin) != requestedAsset.asInt()) {
                    throw new IOException("Hyperliquid builder order ownership identity mismatch");
                }
            }
            Map<String, Object> payload =
                    hyperliquidAuth.createSignedActionRequest(action, expiresAfter);
            Long id = requestIdFactory.createValue();
            Object nonce = payload.get("nonce");
            String message = actionMapper.writeValueAsString(new HyperliquidPostMessage(
                    "post", id, new HyperliquidPostMessage.Request("action", payload)));
            Observable<JsonNode> disconnected = service.subscribeDisconnect().take(1)
                    .flatMap(ignored -> Observable.error(new IOException("Socket disconnected")));
            // Subscribe to disconnect first to cover closure while subscribeSingle is sending.
            return Observable.ambArray(disconnected, service.subscribeSingle(id, message))
                    .take(1)
                    .timeout(responseTimeout, MILLISECONDS)
                    .onErrorResumeNext(error -> Observable.error(error instanceof NotConnectedException
                            ? error : unknownActionOutcome(id, nonce, error)))
                    .map(response -> actionPayload(response, responseType, id, nonce));
        });
    }

    private JsonNode actionPayload(JsonNode response, String expectedType, Long id, Object nonce)
            throws IOException {
        JsonNode envelope = response.path("data").path("response");
        if ("error".equals(envelope.path("type").asText())) {
            String error = explicitText(envelope.get("payload"));
            if (error != null) {
                throw HyperliquidAdapters.adaptError("Action failed: ", error);
            }
        }
        if (!"action".equals(envelope.path("type").asText())) {
            throw unknownActionOutcome(id, nonce, null);
        }
        JsonNode payload = envelope.path("payload");
        if ("err".equals(payload.path("status").asText())) {
            String error = explicitText(payload.get("response"));
            if (error != null) {
                throw HyperliquidAdapters.adaptError("Action failed: ", error);
            }
            throw unknownActionOutcome(id, nonce, null);
        }
        JsonNode statuses = payload.path("response").path("data").path("statuses");
        if (!"ok".equals(payload.path("status").asText())
                || !expectedType.equals(payload.path("response").path("type").asText())
                || !statuses.isArray() || statuses.size() != 1) {
            throw unknownActionOutcome(id, nonce, null);
        }
        JsonNode status = statuses.get(0);
        if (status.isObject() && status.size() == 1 && status.has("error")) {
            String error = explicitText(status.get("error"));
            if (error != null) {
                throw HyperliquidAdapters.adaptError("Action failed: ", error);
            }
            throw unknownActionOutcome(id, nonce, null);
        }
        if ("cancel".equals(expectedType)) {
            if (!"success".equals(status.asText())) {
                String statusError = explicitText(status);
                if (statusError != null) {
                    throw HyperliquidAdapters.adaptError("Order cancellation failed: ", statusError);
                }
                throw unknownActionOutcome(id, nonce, null);
            }
        } else {
            if (!status.isObject() || status.size() != 1
                    || (!status.has("resting") && !status.has("filled"))) {
                throw unknownActionOutcome(id, nonce, null);
            }
            JsonNode orderId = status.has("resting")
                    ? status.path("resting").path("oid") : status.path("filled").path("oid");
            if (!orderId.isIntegralNumber() || !orderId.canConvertToLong() || orderId.asLong() < 0) {
                throw unknownActionOutcome(id, nonce, null);
            }
        }
        return payload;
    }

    private IOException unknownActionOutcome(Long id, Object nonce, Throwable cause) {
        return new IOException("Hyperliquid action outcome unknown (requestId=" + id + ", nonce="
                + nonce + "); reconcile before retrying", cause);
    }

    private String explicitMutationError(JsonNode response) {
        JsonNode envelope = response.path("data").path("response");
        if ("error".equals(envelope.path("type").asText())) {
            return explicitText(envelope.get("payload"));
        }
        JsonNode responsePayload = envelope.path("payload");
        if ("err".equals(responsePayload.path("status").asText())) {
            return explicitText(responsePayload.get("response"));
        }

        JsonNode statuses = responsePayload.path("response").path("data").path("statuses");
        if (statuses.isArray() && !statuses.isEmpty()) {
            String statusError = explicitText(statuses.get(0).get("error"));
            if (statusError != null) {
                return statusError;
            }
        }

        String directError = explicitText(response.path("response").get("error"));
        return directError != null ? directError : explicitText(response.get("error"));
    }

    private String explicitText(JsonNode node) {
        if (node == null || !node.isTextual() || node.asText().trim().isEmpty()) {
            return null;
        }
        return node.asText();
    }

    private ExchangeException orderPlacementFailure(String error) {
        return HyperliquidAdapters.adaptError("Order placement failed: ", error);
    }

    /**
     * Subscribe to order change events for a specific instrument
     *
     * @param instrument The instrument to monitor (null for all instruments)
     * @param args Optional arguments
     * @return Observable stream of order updates
     */
    @Override
    public Observable<Order> getOrderChanges(Instrument instrument, Object... args) {
        return Observable.defer(() -> {
            if (instrument != null) {
                HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
            }
            String owner = hyperliquidAuth.getVaultAddress() != null
                    ? hyperliquidAuth.getVaultAddress() : hyperliquidAuth.getWalletAddress();
            if (owner == null || owner.isEmpty()) {
                return Observable.error(new IOException("Wallet address not configured"));
            }
            String channelId = USER_ORDERS + "." + owner.toLowerCase(java.util.Locale.ROOT);
            return service.subscribeChannel(channelId);
        })
            .doOnError(error -> {
                LOG.error("Error in order changes subscription", error);
            })
            .filter(message -> message.has("channel") &&
                   message.get("channel").asText().equals("orderUpdates"))
            .filter(message -> message.has("data"))
            .flatMap(jsonNode -> {
                JsonNode data = jsonNode.get("data");

                // Handle order updates
                if (data.has("fills") && data.get("fills").isArray()) {
                    // Parse fill updates (implies order state change)
                    Iterable<Order> fillOrders = parseFillUpdates(data.get("fills"), instrument);
                    return Observable.fromIterable(fillOrders);
                }

                if (data.isArray()) {
                    // Parse order updates

                        Iterable<Order> orderUpdates = parseOrderUpdates(data, instrument);
                        return Observable.fromIterable(orderUpdates);

                }

                return Observable.empty();
            });
    }

    /**
     * Parse fill updates from WebSocket message
     */
    private Iterable<Order> parseFillUpdates(JsonNode fills, Instrument filterInstrument) {
        java.util.List<Order> orders = new java.util.ArrayList<>();

        for (JsonNode fill : fills) {
            try {
                // Establish namespace before decoding unrelated owners' economic fields.
                JsonNode coinNode = fill.path("coin");
                if (!coinNode.isTextual()
                        || !coinNode.textValue().matches("[^\\s:/]+(?::[^\\s:/]+)?")) {
                    throw new IOException("Missing or malformed Hyperliquid fill order identity");
                }
                String coin = coinNode.textValue();
                String dex = metadataLoader.getDex();
                if (dex.isEmpty() ? coin.indexOf(':') >= 0 : !coin.startsWith(dex + ":")) continue;
                org.knowm.xchange.hyperliquid.dto.trade.Order hyperliquidOrder =
                    mapper.treeToValue(fill,
                        org.knowm.xchange.hyperliquid.dto.trade.Order.class);
                Order order = HyperliquidAdapters.adaptOrder(hyperliquidOrder, metadataLoader);

                // Filter by instrument if specified
                if (filterInstrument == null ||
                        order.getInstrument().equals(filterInstrument)) {
                    orders.add(order);
                }
            } catch (Exception e) {
                throw new ExchangeException("Malformed Hyperliquid fill order update", e);
            }
        }

        return orders;
    }

    /**
     * Parse order updates from WebSocket message
     */
    private Iterable<Order> parseOrderUpdates(JsonNode orders, Instrument filterInstrument) {
        java.util.List<Order> orderList = new java.util.ArrayList<>();

        for (JsonNode orderNode : orders) {
            if (orderNode.has("order")) {

                try {
                    // Only a well-formed identity can safely exclude a foreign row.
                    JsonNode coinNode = orderNode.path("order").path("coin");
                    if (!coinNode.isTextual()
                            || !coinNode.textValue().matches("[^\\s:/]+(?::[^\\s:/]+)?")) {
                        throw new IOException("Missing or malformed Hyperliquid order identity");
                    }
                    String coin = coinNode.textValue();
                    String dex = metadataLoader.getDex();
                    if (dex.isEmpty() ? coin.indexOf(':') >= 0 : !coin.startsWith(dex + ":")) continue;
                    org.knowm.xchange.hyperliquid.dto.trade.Order hyperliquidOrder =
                            mapper.treeToValue(orderNode.get("order"),
                                    org.knowm.xchange.hyperliquid.dto.trade.Order.class);
                    // Keep event time as well as the selected full instrument identity.
                    Date statusTimestamp = orderNode.hasNonNull("statusTimestamp")
                            ? new Date(orderNode.get("statusTimestamp").asLong())
                            : new Date(hyperliquidOrder.getTimestamp());
                    Order order = LimitOrder.Builder.from(
                            HyperliquidAdapters.adaptOrder(hyperliquidOrder, metadataLoader))
                            .timestamp(statusTimestamp).build();
                    if (orderNode.has("status")) {
                        Order.OrderStatus status = HyperliquidAdapters.adaptOrderStatus(orderNode.get("status").asText());
                        order.setOrderStatus(status);
                    }
                    // Filter by instrument if specified
                    if (filterInstrument == null ||
                            order.getInstrument().equals(filterInstrument)) {
                        orderList.add(order);
                    }
                } catch (Exception e) {
                    throw new ExchangeException("Malformed Hyperliquid order update", e);
                }

            }
        }

        return orderList;
    }

    /**
     * Subscribe to user fill (trade execution) events
     * Subscribes to the userFills WebSocket channel as per:
     * https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions
     *
     * @param instrument The instrument to monitor (used for filtering, null for all instruments)
     * @param args Optional arguments
     * @return Observable stream of UserTrade updates
     */
    @Override
    public Observable<UserTrade> getUserTrades(Instrument instrument, Object... args) {
        return Observable.defer(() -> {
            if (instrument != null) {
                HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
            }
            String owner = hyperliquidAuth.getVaultAddress() != null
                    ? hyperliquidAuth.getVaultAddress() : hyperliquidAuth.getWalletAddress();
            if (owner == null || owner.isEmpty()) {
                return Observable.error(new IOException("Wallet address not configured"));
            }
            String channelId = USER_FILLS + "." + owner.toLowerCase(java.util.Locale.ROOT);
            return service.subscribeChannel(channelId);
        })
            .doOnError(error -> {
                LOG.error("Error in user fills subscription", error);
            })
            .filter(message -> message.has("channel") &&
                   message.get("channel").asText().equals("userFills"))
            .filter(message -> message.has("data"))
            .flatMap(jsonNode -> {
                JsonNode data = jsonNode.get("data");

                // Parse fills array
                if (data.has("fills") && data.get("fills").isArray()) {
                    java.util.List<UserTrade> userTrades = parseFills(data.get("fills"), instrument);
                    return Observable.fromIterable(userTrades);
                }

                return Observable.empty();
            });
    }

    /**
     * Parse fills from WebSocket message into UserTrades
     */
    private java.util.List<UserTrade> parseFills(JsonNode fills, Instrument filterInstrument) {
        java.util.List<UserTrade> userTrades = new java.util.ArrayList<>();

        for (JsonNode fillNode : fills) {
            try {
                // Namespace isolation precedes typed decoding, but never guesses identity.
                JsonNode coinNode = fillNode.path("coin");
                if (!coinNode.isTextual()
                        || !coinNode.textValue().matches("[^\\s:/]+(?::[^\\s:/]+)?")) {
                    throw new IOException("Missing or malformed Hyperliquid fill identity");
                }
                String coin = coinNode.textValue();
                String dex = metadataLoader.getDex();
                if (dex.isEmpty() ? coin.indexOf(':') >= 0 : !coin.startsWith(dex + ":")) continue;
                org.knowm.xchange.hyperliquid.dto.trade.Fill hyperliquidFill =
                    mapper.treeToValue(fillNode,
                        org.knowm.xchange.hyperliquid.dto.trade.Fill.class);
                UserTrade userTrade = HyperliquidAdapters.adaptUserTrade(hyperliquidFill, metadataLoader);

                // Filter by instrument if specified
                if (filterInstrument == null ||
                        userTrade.getInstrument().equals(filterInstrument)) {
                    userTrades.add(userTrade);
                }
            } catch (Exception e) {
                throw new ExchangeException("Malformed Hyperliquid fill update", e);
            }
        }

        return userTrades;
    }

    /**
     * Get asset index for a coin name
     * Delegates to shared metadata loader
     */
    private int getAssetIndex(String name) throws java.io.IOException {
        return metadataLoader.getAssetIndex(name);
    }

}

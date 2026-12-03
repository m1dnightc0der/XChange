package org.knowm.xchange.hyperliquid;

import org.knowm.xchange.currency.Currency;
import org.knowm.xchange.currency.CurrencyPair;
import org.knowm.xchange.derivative.FuturesContract;
import org.knowm.xchange.dto.Order;
import org.knowm.xchange.dto.account.Balance;
import org.knowm.xchange.dto.account.OpenPosition;
import org.knowm.xchange.dto.account.Wallet;
import org.knowm.xchange.dto.marketdata.*;
import org.knowm.xchange.dto.trade.LimitOrder;
import org.knowm.xchange.dto.trade.OpenOrders;
import org.knowm.xchange.hyperliquid.dto.Cloid;
import org.knowm.xchange.hyperliquid.dto.account.HyperliquidAssetPosition;
import org.knowm.xchange.hyperliquid.dto.account.HyperliquidClearinghouseState;
import org.knowm.xchange.hyperliquid.dto.account.HyperliquidPositionData;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidAllMids;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidCandleSnapshot;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidL2Book;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidTrade;
import org.knowm.xchange.hyperliquid.dto.trade.PlaceOrderResponse;
import org.knowm.xchange.hyperliquid.dto.trade.Side;
import org.knowm.xchange.exceptions.ExchangeException;
import org.knowm.xchange.exceptions.NonceException;
import org.knowm.xchange.instrument.Instrument;

import org.knowm.xchange.hyperliquid.service.HyperliquidMetadataLoader;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Utility class to adapt between Hyperliquid DTOs and XChange DTOs
 */
public class HyperliquidAdapters {

    /** Shared public error entry point for Hyperliquid REST and WebSocket mutations. */
    public static ExchangeException adaptError(String context, String error) {
        String normalizedContext = context == null ? "" : context;
        String normalizedError = error == null ? "Unknown Hyperliquid error" : error;
        return HyperliquidExceptionAdapter.adapt(normalizedContext, normalizedError);
    }

    public static NonceException adaptNonceFailure(Throwable failure) {
        return HyperliquidExceptionAdapter.nonceException(failure);
    }

    /**
     * Adapt instrument to coin symbol for Hyperliquid API
     */
    public static String adaptInstrumentToCoin(Instrument instrument) {
        if (instrument instanceof FuturesContract) {
            FuturesContract pair = (FuturesContract) instrument;
            return pair.getCurrencyPair().getBase().getCurrencyCode();
        } else {

            return instrument.getBase().getCurrencyCode() + "-" + instrument.getCounter().getCurrencyCode();
        }

    }

    /** Resolve a scoped perpetual without sending Currency-normalized text to the venue. */
    public static String adaptInstrumentToCoin(
            Instrument instrument, HyperliquidMetadataLoader metadataLoader) throws IOException {
        // Legacy native trading/cancellation callers use CurrencyPair for perpetuals.
        // Builder contracts require their qualified FuturesContract identity.
        if (!(instrument instanceof FuturesContract)
                && !(metadataLoader.getDex().isEmpty() && instrument instanceof CurrencyPair)) {
            throw new IllegalArgumentException("Hyperliquid perpetual instrument required");
        }
        String coin = metadataLoader.getWireCoin(instrument.getBase().getCurrencyCode());
        if (!metadataLoader.getDex().isEmpty()
                && !metadataLoader.getCollateralCurrency().equals(instrument.getCounter())) {
            throw new IllegalArgumentException("Instrument counter differs from DEX collateral");
        }
        return coin;
    }

    /** Resolve inbound identity using selected metadata; preserve native USD representation. */
    public static Instrument adaptInstrument(
            String instrumentName, HyperliquidMetadataLoader metadataLoader) throws IOException {
        String coin = metadataLoader.getWireCoin(instrumentName);
        return metadataLoader.getDex().isEmpty()
                ? adaptInstrument(coin)
                : new FuturesContract(
                        new CurrencyPair(Currency.getInstance(coin), metadataLoader.getCollateralCurrency()),
                        "PERPETUAL");
    }

    /**
     * Adapt Hyperliquid allMids response to XChange Ticker
     */
    public static Ticker adaptTicker(HyperliquidAllMids allMids, Instrument instrument) {
        String coin = adaptInstrumentToCoin(instrument);
        BigDecimal midPrice = allMids.getValue(coin);

        if (midPrice == null) {
            return null;
        }

        return new Ticker.Builder()
                .instrument(instrument)
                .last(midPrice)
                .timestamp(new Date())
                .build();
    }


    private static List<LimitOrder> adaptOrdersList(
            TreeMap<BigDecimal, BigDecimal> map, Order.OrderType type, Instrument instrument, Date timestamp) {
        return map.entrySet().stream()
                .map(e -> new LimitOrder(type, e.getValue(), instrument, null, timestamp, e.getKey()))
                .collect(Collectors.toList());
    }

    /**
     * Adapt Hyperliquid L2Book response to XChange OrderBook
     */
    public static OrderBook adaptOrderBook(HyperliquidL2Book l2Book, Instrument instrument) {
        List<LimitOrder> bids =
                adaptOrdersList(l2Book.getBids(), Order.OrderType.BID, instrument, l2Book.getTimestamp());
        List<LimitOrder> asks =
                adaptOrdersList(l2Book.getAsks(), Order.OrderType.ASK, instrument, l2Book.getTimestamp());
        return new OrderBook(l2Book.getTimestamp(), asks, bids);
    }

    public static Trades adaptTrades(List<HyperliquidTrade> hyperliquidTrades, Instrument instrument) {

        return new Trades(
                hyperliquidTrades.stream()
                        .map(trade -> adaptTrade(trade, instrument))
                        .collect(Collectors.toList()));
    }

    public static Trade adaptTrade(HyperliquidTrade trade, Instrument instrument) {
        return new Trade.Builder()
                .type(adapt(trade.getSide()))
                .originalAmount((adapt(trade.getSide()).equals(Order.OrderType.ASK) || adapt(trade.getSide()).equals(Order.OrderType.EXIT_BID)) ? trade.getSize().abs().negate() : trade.getSize().abs())
                .instrument(instrument)
                .price(trade.getPrice())
                .timestamp(new Date(trade.getTime()))
                .id(trade.getTid().toString())
                .build();
    }

    /**
     * Adapt Hyperliquid CandleSnapshot to XChange CandleStickData
     */

    public static Order.OrderType adapt(Side side) {
        switch (side) {
            case B:
                return Order.OrderType.BID;
            case A:
                return Order.OrderType.ASK;
            default:
                throw new RuntimeException("Not supported order side: " + side);
        }
    }

    public static CandleStickData adaptCandleStickData(HyperliquidCandleSnapshot candleSnapshot, Instrument instrument) {
        List<org.knowm.xchange.dto.marketdata.CandleStick> candleSticks = new ArrayList<>();

        if (candleSnapshot.getTimestamps() != null && !candleSnapshot.getTimestamps().isEmpty()) {
            for (int i = 0; i < candleSnapshot.getTimestamps().size(); i++) {
                if (i < candleSnapshot.getOpens().size() &&
                        i < candleSnapshot.getHighs().size() &&
                        i < candleSnapshot.getLows().size() &&
                        i < candleSnapshot.getCloses().size() &&
                        i < candleSnapshot.getVolumes().size()) {

                    org.knowm.xchange.dto.marketdata.CandleStick candleStick =
                            new org.knowm.xchange.dto.marketdata.CandleStick.Builder()
                                    .timestamp(new Date(candleSnapshot.getTimestamps().get(i)))
                                    .open(candleSnapshot.getOpens().get(i))
                                    .high(candleSnapshot.getHighs().get(i))
                                    .low(candleSnapshot.getLows().get(i))
                                    .close(candleSnapshot.getCloses().get(i))
                                    .volume(candleSnapshot.getVolumes().get(i))
                                    .build();
                    candleSticks.add(candleStick);
                }
            }
        }

        return new CandleStickData(instrument, candleSticks);
    }

    public static Instrument adaptInstrument(String instrumentName) {


        return new FuturesContract(new CurrencyPair(instrumentName, "USD"), "PERPETUAL");

    }


    public static Order adaptOrder(org.knowm.xchange.hyperliquid.dto.trade.Order order) {
        return adaptOrder(order, new Date(order.getTimestamp()));
    }

    public static Order adaptOrder(
            org.knowm.xchange.hyperliquid.dto.trade.Order order,
            Date eventTimestamp) {
        Order.OrderType type = adapt(order.getSide());
        Instrument instrument = adaptInstrument(order.getCoin());
        Order.Builder builder;
        builder = new LimitOrder.Builder(type, instrument).limitPrice(order.getPrice());

        builder

                .id(order.getOid())
                .userReference(Cloid.toMinimalHexString(order.getCloid()))
                .timestamp(eventTimestamp == null ? new Date(order.getTimestamp()) : eventTimestamp)
                .averagePrice(order.getPrice())
                .originalAmount(order.getOrigSz())
                .cumulativeAmount(order.getOrigSz().subtract(order.getSz()));

        return builder.build();
    }

    /** Adapt one explicitly owned order; never relabel a foreign order into this scope. */
    public static Order adaptOrder(
            org.knowm.xchange.hyperliquid.dto.trade.Order order,
            HyperliquidMetadataLoader metadataLoader) throws IOException {
        Instrument instrument = adaptInstrument(order.getCoin(), metadataLoader);
        return new LimitOrder.Builder(adapt(order.getSide()), instrument)
                .limitPrice(order.getPrice())
                .id(order.getOid())
                .userReference(Cloid.toMinimalHexString(order.getCloid()))
                .timestamp(new Date(order.getTimestamp()))
                .averagePrice(order.getPrice())
                .originalAmount(order.getOrigSz())
                .cumulativeAmount(order.getOrigSz().subtract(order.getSz()))
                .build();
    }

    /** Account snapshots may include other DEXs; only the selected namespace is exposed. */
    public static OpenOrders adaptOpenOrders(
            List<org.knowm.xchange.hyperliquid.dto.trade.Order> orders,
            HyperliquidMetadataLoader metadataLoader) throws IOException {
        if (orders == null) {
            throw new IOException("Missing Hyperliquid open orders response");
        }
        List<LimitOrder> selected = new ArrayList<>();
        String dex = metadataLoader.getDex();
        for (org.knowm.xchange.hyperliquid.dto.trade.Order order : orders) {
            if (order == null || order.getCoin() == null) {
                throw new IOException("Malformed Hyperliquid open order");
            }
            String coin = order.getCoin();
            if (dex.isEmpty() ? coin.indexOf(':') < 0 : coin.startsWith(dex + ":")) {
                selected.add((LimitOrder) adaptOrder(order, metadataLoader));
            }
        }
        return new OpenOrders(selected);
    }

    public static OpenOrders adaptOpenOrders(List<org.knowm.xchange.hyperliquid.dto.trade.Order> orders) {
        List<LimitOrder> limitOrders = new ArrayList<>();
        List<Order> otherOrders = new ArrayList<>();

        orders.forEach(
                o -> {
                    Order order = HyperliquidAdapters.adaptOrder(o);
                    if (order instanceof LimitOrder) {
                        limitOrders.add((LimitOrder) order);
                    } else {
                        otherOrders.add(order);
                    }
                });

        return new OpenOrders(limitOrders, otherOrders);
    }

    public static Order.OrderStatus adaptOrderStatus(String state) {

        switch (state.toLowerCase()) {
            case "open":
            case "triggered":
                return Order.OrderStatus.OPEN;
            case "filled":
                return Order.OrderStatus.FILLED;
            case "rejected":
            case "margincanceled":
            case "tickrejected":
            case "mintradentlrejected":
            case "perpmarginrejected":
            case "reduceonlyrejected":
            case "badalopxrejected":
            case "ioccancelrejected":
            case "badtriggerpxrejected":
            case "marketordernoliquidityrejected":
            case "positionincreaseatopeninterestcaprejected":
            case "positionflipatopeninterestcaprejected":
            case "tooaggressiveatopeninterestcaprejected":
            case "openinterestincreaserejected":
            case "insufficientspotbalancerejected":
            case "oraclerejected":
            case "perpmaxpositionrejected":
                return Order.OrderStatus.REJECTED;
            case "cancelled":
            case "canceled":
            case "vaultwithdrawalcanceled":
            case "openinterestcapcanceled":
            case "selftradecanceled":
            case "reduceonlycanceled":
            case "siblingfilledcanceled":
            case "delistedcanceled":
            case "liquidatedcanceled":
            case "scheduledcancel":
                return Order.OrderStatus.CANCELED;
            case "archive":
            default:
                return Order.OrderStatus.UNKNOWN;
        }
    }


    public static Cloid adaptUserReferenceToCoid(String userRef) {
        Cloid cloid=null;
        if (userRef != null && !userRef.isEmpty()) {
            // Handle hex string input - pad to 32 hex characters if needed
            String hexValue = userRef.startsWith("0x") ? userRef.substring(2) : userRef;
            // Pad to 32 characters (16 bytes)
            String paddedHex = String.format("%032x", new java.math.BigInteger(hexValue, 16));
            cloid = Cloid.fromStr("0x" + paddedHex);

        }
        return cloid;
    }

    // ========== Order Placement Helpers ==========

    /**
     * Create order wire in Hyperliquid format
     * Common method used by both REST and WebSocket order placement
     *
     * @param assetIndex Asset index from metadata
     * @param isBuy      True for buy, false for sell
     * @param limitPx    Limit price
     * @param size       Order size
     * @param reduceOnly True for reduce-only orders
     * @param orderType  Order type structure (GTC, IOC, ALO, etc.)
     * @param cloid      Client order ID (optional, must be 16-byte hex string)
     * @return Order wire Map ready for inclusion in action
     */
    public static Map<String, Object> createOrderWire(
            int assetIndex,
            boolean isBuy,
            double limitPx,
            double size,
            boolean reduceOnly,
            Map<String, Object> orderType,
            Cloid cloid) {

        Map<String, Object> orderWire = new LinkedHashMap<>();
        orderWire.put("a", assetIndex);                    // asset index
        orderWire.put("b", isBuy);                         // is_buy
        orderWire.put("p", floatToWire(limitPx));          // price as string
        orderWire.put("s", floatToWire(size));             // size as string
        orderWire.put("r", reduceOnly);                    // reduce_only
        orderWire.put("t", orderType);                     // order_type

        // Add client order ID if provided
        if (cloid != null) {
            orderWire.put("c", cloid.toRaw());
        }

        return orderWire;
    }

    /** Validate and serialize exact perpetual decimals without economic rounding. */
    public static Map<String, Object> createOrderWire(
            int assetIndex,
            boolean isBuy,
            BigDecimal limitPx,
            BigDecimal size,
            boolean reduceOnly,
            Map<String, Object> orderType,
            Cloid cloid,
            int szDecimals) {
        if (szDecimals < 0 || szDecimals > 6) {
            throw new IllegalArgumentException("Invalid Hyperliquid perpetual size precision");
        }
        if (limitPx == null || size == null || limitPx.signum() <= 0 || size.signum() <= 0) {
            throw new IllegalArgumentException("Hyperliquid price and size must be positive");
        }
        BigDecimal price = limitPx.stripTrailingZeros();
        BigDecimal quantity = size.stripTrailingZeros();
        if (quantity.scale() > szDecimals) {
            throw new IllegalArgumentException("Hyperliquid size exceeds instrument precision");
        }
        if (price.scale() > 6 - szDecimals
                || (price.scale() > 0 && price.precision() > 5)) {
            throw new IllegalArgumentException("Hyperliquid price exceeds instrument precision");
        }

        Map<String, Object> orderWire = new LinkedHashMap<>();
        orderWire.put("a", assetIndex);
        orderWire.put("b", isBuy);
        orderWire.put("p", price.toPlainString());
        orderWire.put("s", quantity.toPlainString());
        orderWire.put("r", reduceOnly);
        orderWire.put("t", orderType);
        if (cloid != null) {
            orderWire.put("c", cloid.toRaw());
        }
        return orderWire;
    }

    /**
     * Create order action wrapper
     * Common method used by both REST and WebSocket order placement
     *
     * @param orderWires List of order wires
     * @param builder    Optional builder info
     * @return Action Map ready for signing
     */
    public static Map<String, Object> createOrderAction(
            java.util.List<Map<String, Object>> orderWires,
            Map<String, Object> builder) {

        Map<String, Object> action = new LinkedHashMap<>();
        action.put("type", "order");
        action.put("orders", orderWires);
        action.put("grouping", "na");

        // Add builder info if provided
        if (builder != null) {
            // Normalize builder address to lowercase (matching Python SDK)
            if (builder.containsKey("b")) {
                String builderAddress = (String) builder.get("b");
                if (builderAddress != null) {
                    builder.put("b", builderAddress.toLowerCase());
                }
            }
            action.put("builder", builder);
        }

        return action;
    }

    /**
     * Match a batch order response to the members of the submitted order action.
     *
     * <p>A whole-payload error applies to every member. Per-order statuses are positional; absent
     * response entries deliberately remain {@code null} because their outcome is unresolved.
     */
    public static List<ExchangeException> adaptBatchOrderErrors(
            Map<String, Object> orderAction, PlaceOrderResponse response) {
        Object rawOrders = orderAction == null ? null : orderAction.get("orders");
        int orderCount = rawOrders instanceof List ? ((List<?>) rawOrders).size() : 0;
        List<ExchangeException> errors = new ArrayList<>(Collections.nCopies(orderCount, null));

        if (response == null) {
            return errors;
        }

        String payloadError = response.getErrorMessage();
        if (payloadError != null && !payloadError.trim().isEmpty()) {
            for (int i = 0; i < orderCount; i++) {
                errors.set(i, adaptError("Order placement failed: ", payloadError));
            }
            return errors;
        }

        PlaceOrderResponse.OrderResponseData responseData = response.getOrderResponseData();
        List<PlaceOrderResponse.OrderStatus> statuses =
                responseData == null || responseData.getData() == null
                        ? null
                        : responseData.getData().getStatuses();
        if (statuses == null) {
            return errors;
        }

        for (int i = 0; i < Math.min(orderCount, statuses.size()); i++) {
            PlaceOrderResponse.OrderStatus status = statuses.get(i);
            if (status != null && status.getError() != null && !status.getError().trim().isEmpty()) {
                errors.set(i, adaptError("Order placement failed: ", status.getError()));
            }
        }
        return errors;
    }

    /**
     * Create signed request body for action
     * Common method used by both REST and WebSocket order placement
     *
     * @param action       The action to sign
     * @param nonce        Timestamp in milliseconds
     * @param signature    EIP-712 signature
     * @param vaultAddress Vault address (or null)
     * @param expiresAfter Expiration timestamp (or null)
     * @return Request body Map ready for API call
     */
    public static Map<String, Object> createSignedRequestBody(
            Map<String, Object> action,
            long nonce,
            Map<String, Object> signature,
            String vaultAddress,
            Long expiresAfter) {

        Map<String, Object> requestBody = new LinkedHashMap<>();
        requestBody.put("action", action);
        requestBody.put("nonce", nonce);
        requestBody.put("signature", signature);
        requestBody.put("vaultAddress", vaultAddress);
        requestBody.put("expiresAfter", expiresAfter);

        return requestBody;
    }

    /**
     * Create order type structure based on order type string
     * Common method used by both REST and WebSocket order placement
     *
     * @param orderType Type string: "gtc", "ioc", "alo", "limit", "market"
     * @return Order type Map
     */
    public static Map<String, Object> createOrderType(String orderType) {
        Map<String, Object> orderTypeMap = new LinkedHashMap<>();

        switch (orderType.toLowerCase()) {
            case "gtc":
            case "limit": {
                Map<String, Object> limitType = new LinkedHashMap<>();
                limitType.put("tif", "Gtc");
                orderTypeMap.put("limit", limitType);
                break;
            }
            case "ioc": {
                Map<String, Object> limitType = new LinkedHashMap<>();
                limitType.put("tif", "Ioc");
                orderTypeMap.put("limit", limitType);
                break;
            }
            case "alo": {
                Map<String, Object> limitType = new LinkedHashMap<>();
                limitType.put("tif", "Alo");
                orderTypeMap.put("limit", limitType);
                break;
            }
            case "market": {
                Map<String, Object> marketType = new LinkedHashMap<>();
                orderTypeMap.put("market", marketType);
                break;
            }
            default: {
                // Default to GTC limit order
                Map<String, Object> limitType = new LinkedHashMap<>();
                limitType.put("tif", "Gtc");
                orderTypeMap.put("limit", limitType);
                break;
            }
        }

        return orderTypeMap;
    }

    /**
     * Convert float to wire format matching Python SDK's float_to_wire
     * Ensures proper decimal normalization and validates rounding
     * See: hyperliquid/utils/signing.py lines 438-445
     *
     * @param x The number to format
     * @return Formatted string
     */
    public static String floatToWire(double x) {
        // Round to 8 decimal places
        String rounded = String.format(java.util.Locale.US, "%.8f", x);

        // Validate no significant rounding occurred (matching Python's 1e-12 threshold)
        double roundedValue = Double.parseDouble(rounded);
        if (Math.abs(roundedValue - x) >= 1e-12) {
            throw new IllegalArgumentException("float_to_wire causes rounding: " + x);
        }

        // Handle -0 case
        if (rounded.equals("-0") || rounded.equals("-0.00000000")) {
            rounded = "0.00000000";
        }

        // Normalize using BigDecimal (matching Python's Decimal.normalize())
        java.math.BigDecimal decimal = new java.math.BigDecimal(rounded);
        decimal = decimal.stripTrailingZeros();

        // Return plain string representation (no scientific notation)
        return decimal.toPlainString();
    }

    /**
     * Adapt Hyperliquid Fill to XChange UserTrade
     *
     * @param fill The Hyperliquid fill
     * @return XChange UserTrade
     */
    public static org.knowm.xchange.dto.trade.UserTrade adaptUserTrade(
            org.knowm.xchange.hyperliquid.dto.trade.Fill fill) {

        // Convert side (A=ask/sell, B=bid/buy)
        Order.OrderType type = fill.isBuy() ? Order.OrderType.BID : Order.OrderType.ASK;

        // Convert coin to instrument
        Instrument instrument = adaptInstrument(fill.getCoin());

        // Parse fee currency from feeToken (e.g., "USDC")
        org.knowm.xchange.currency.Currency feeCurrency = null;
        if (fill.getFeeToken() != null) {
            try {
                feeCurrency = org.knowm.xchange.currency.Currency.getInstance(fill.getFeeToken());
            } catch (Exception e) {
                // If currency parsing fails, leave as null
            }
        }

        return new org.knowm.xchange.dto.trade.UserTrade.Builder()
                .type(type)
                .originalAmount(fill.getSizeAsBigDecimal())
                .instrument(instrument)
                .price(fill.getPriceAsBigDecimal())
                .timestamp(new Date(fill.getTime()))
                .id(fill.getTradeId() != null ? fill.getTradeId().toString() : null)
                .orderId(fill.getOrderId() != null ? fill.getOrderId().toString() : null)
                .feeAmount(fill.getFeeAsBigDecimal())
                .feeCurrency(feeCurrency)
                .build();
    }

    /**
     * Adapt list of Hyperliquid Fills to list of XChange UserTrades
     *
     * @param fills List of Hyperliquid fills
     * @return List of XChange UserTrades
     */
    public static List<org.knowm.xchange.dto.trade.UserTrade> adaptUserTrades(
            List<org.knowm.xchange.hyperliquid.dto.trade.Fill> fills) {
        return fills.stream()
                .map(HyperliquidAdapters::adaptUserTrade)
                .collect(Collectors.toList());
    }

    /** Preserve exchange fill identity and fee denomination in the selected instrument namespace. */
    public static org.knowm.xchange.dto.trade.UserTrade adaptUserTrade(
            org.knowm.xchange.hyperliquid.dto.trade.Fill fill,
            HyperliquidMetadataLoader metadataLoader) throws IOException {
        if (fill == null || fill.getCoin() == null) {
            throw new IOException("Missing Hyperliquid fill identity");
        }
        Instrument instrument = adaptInstrument(fill.getCoin(), metadataLoader);
        return org.knowm.xchange.dto.trade.UserTrade.Builder.from(adaptUserTrade(fill))
                .instrument(instrument).build();
    }

    public static List<org.knowm.xchange.dto.trade.UserTrade> adaptUserTrades(
            List<org.knowm.xchange.hyperliquid.dto.trade.Fill> fills,
            HyperliquidMetadataLoader metadataLoader) throws IOException {
        if (fills == null) {
            throw new IOException("Missing Hyperliquid fills response");
        }
        List<org.knowm.xchange.dto.trade.UserTrade> selected = new ArrayList<>();
        String dex = metadataLoader.getDex();
        for (org.knowm.xchange.hyperliquid.dto.trade.Fill fill : fills) {
            if (fill == null || fill.getCoin() == null) {
                throw new IOException("Malformed Hyperliquid fill identity");
            }
            String coin = fill.getCoin();
            if (dex.isEmpty() ? coin.indexOf(':') < 0 : coin.startsWith(dex + ":")) {
                selected.add(adaptUserTrade(fill, metadataLoader));
            }
        }
        return selected;
    }

    // ========== Account Info Adapters ==========

    /**
     * Adapt Hyperliquid clearinghouse state to XChange Wallet.
     * Creates a wallet with USD balance based on account value and withdrawable amount.
     *
     * @param state The Hyperliquid clearinghouse state
     * @return XChange Wallet with balance and MMR information
     */
    public static Wallet adaptWallet(HyperliquidClearinghouseState state) {
        if (state == null || state.getMarginSummary() == null) {
            return null;
        }

        BigDecimal accountValue = new BigDecimal(state.getMarginSummary().getAccountValue());
        BigDecimal withdrawable = state.getWithdrawable() != null
                ? new BigDecimal(state.getWithdrawable())
                : BigDecimal.ZERO;
        BigDecimal marginUsed = state.getMarginSummary().getTotalMarginUsed() != null
                ? new BigDecimal(state.getMarginSummary().getTotalMarginUsed())
                : BigDecimal.ZERO;

        // Calculate MMR: crossMaintenanceMarginUsed / marginSummary.accountValue
        BigDecimal mmr = null;
        if (state.getCrossMaintenanceMarginUsed() != null && accountValue.compareTo(BigDecimal.ZERO) > 0) {
            BigDecimal crossMaintenanceMarginUsed = new BigDecimal(state.getCrossMaintenanceMarginUsed());
            mmr = crossMaintenanceMarginUsed.divide(accountValue, 8, java.math.RoundingMode.HALF_UP);
        }

        // Create USD balance with account value as total, withdrawable as available
        Balance usdBalance = new Balance(
                Currency.USD,
                accountValue,
                withdrawable,
                marginUsed
        );

        return new Wallet.Builder()
                .id("trading")
                .name("trading")
                .balances(Collections.singletonList(usdBalance))
                .features(Collections.singleton(Wallet.WalletFeature.FUTURES_TRADING))
                .mmr(mmr)
                .build();
    }

    /** Adapt a verified independent collateral pool without inventing missing balances. */
    public static Wallet adaptWallet(
            HyperliquidClearinghouseState state, Currency collateral, String walletId) {
        if (state == null || state.getMarginSummary() == null || collateral == null
                || walletId == null || walletId.isEmpty()
                || state.getMarginSummary().getAccountValue() == null
                || state.getMarginSummary().getTotalMarginUsed() == null
                || state.getWithdrawable() == null) {
            throw new IllegalArgumentException("Missing Hyperliquid collateral balance fields");
        }
        Wallet legacy = adaptWallet(state);
        Balance balance = new Balance(collateral,
                new BigDecimal(state.getMarginSummary().getAccountValue()),
                new BigDecimal(state.getWithdrawable()),
                new BigDecimal(state.getMarginSummary().getTotalMarginUsed()));
        return new Wallet.Builder().id(walletId).name(walletId)
                .balances(Collections.singletonList(balance))
                .features(legacy.getFeatures()).mmr(legacy.getMmr()).build();
    }

    /** Risk summary only: no cash is duplicated into the strategy's trading wallet. */
    public static Wallet adaptTradingMmrWallet(BigDecimal mmr) {
        return new Wallet.Builder().id("trading").name("trading")
                .balances(Collections.emptyList())
                .features(Collections.singleton(Wallet.WalletFeature.FUTURES_TRADING))
                .mmr(mmr).build();
    }

    /** Adapt one complete owner-wide USDC risk snapshot; every mapping is request-local. */
    public static List<Wallet> adaptUnifiedWallets(
            Object spotState, Object spotMeta, String owner, String environment) throws IOException {
        if (!(spotState instanceof Map<?, ?>) || !(spotMeta instanceof Map<?, ?>)
                || owner == null || owner.trim().isEmpty()
                || !("mainnet".equals(environment) || "testnet".equals(environment))) {
            throw new IOException("Missing Hyperliquid unified account inputs");
        }
        Object tokens = ((Map<?, ?>) spotMeta).get("tokens");
        Object balances = ((Map<?, ?>) spotState).get("balances");
        Object availability = ((Map<?, ?>) spotState).get("tokenToAvailableAfterMaintenance");
        if (!(tokens instanceof List<?>) || !(balances instanceof List<?>)
                || !(availability instanceof List<?>)) {
            throw new IOException("Missing Hyperliquid unified token, balance or availability list");
        }
        Map<Integer, String> tokenNames = new HashMap<>();
        Set<String> names = new HashSet<>();
        Integer usdcToken = null;
        for (Object token : (List<?>) tokens) {
            if (!(token instanceof Map<?, ?>)) {
                throw new IOException("Malformed Hyperliquid unified token metadata");
            }
            Map<?, ?> fields = (Map<?, ?>) token;
            int index = unifiedTokenIndex(fields.get("index"));
            Object name = fields.get("name");
            if (!(name instanceof String) || !((String) name).matches("[^\\s:/]+")
                    || tokenNames.putIfAbsent(index, (String) name) != null
                    || !names.add((String) name)) {
                throw new IOException("Malformed or duplicate Hyperliquid unified token identity");
            }
            if ("USDC".equals(name)) {
                usdcToken = index;
            }
        }
        if (usdcToken == null) {
            throw new IOException("Unsupported Hyperliquid unified risk input: missing USDC metadata");
        }
        Map<Integer, BigDecimal> availableByToken = new HashMap<>();
        boolean empty = true;
        for (Object tuple : (List<?>) availability) {
            if (!(tuple instanceof List<?>) || ((List<?>) tuple).size() != 2) {
                throw new IOException("Malformed Hyperliquid maintenance availability tuple");
            }
            List<?> pair = (List<?>) tuple;
            int index = unifiedTokenIndex(pair.get(0));
            BigDecimal amount = unifiedDecimal(pair.get(1));
            if (!tokenNames.containsKey(index) || availableByToken.putIfAbsent(index, amount) != null) {
                throw new IOException("Unknown or duplicate Hyperliquid availability token");
            }
            empty &= amount.signum() == 0;
        }
        Set<Integer> balanceTokens = new HashSet<>();
        List<Wallet> wallets = new ArrayList<>();
        BigDecimal usdcTotal = null;
        for (Object balance : (List<?>) balances) {
            if (!(balance instanceof Map<?, ?>)) {
                throw new IOException("Malformed Hyperliquid unified cash balance");
            }
            Map<?, ?> fields = (Map<?, ?>) balance;
            int index = unifiedTokenIndex(fields.get("token"));
            String name = tokenNames.get(index);
            if (name == null || !name.equals(fields.get("coin")) || !balanceTokens.add(index)) {
                throw new IOException("Unknown, mismatched or duplicate Hyperliquid balance token");
            }
            BigDecimal total = unifiedDecimal(fields.get("total"));
            BigDecimal hold = unifiedDecimal(fields.get("hold"));
            if (hold.signum() < 0) {
                throw new IOException("Negative Hyperliquid unified balance hold");
            }
            empty &= total.signum() == 0 && hold.signum() == 0;
            if (index == usdcToken) {
                usdcTotal = total;
            }
            String id = "hyperliquid:" + environment + ":" + owner.toLowerCase(Locale.ROOT)
                    + ":unified:" + index;
            Balance cash = new Balance(Currency.getInstance(name), total,
                    total.subtract(hold).max(BigDecimal.ZERO), hold);
            wallets.add(new Wallet.Builder().id(id).name(id)
                    .balances(Collections.singletonList(cash)).build());
        }
        if (!balanceTokens.containsAll(availableByToken.keySet())) {
            throw new IOException("Hyperliquid maintenance availability has no matching balance");
        }
        BigDecimal mmr;
        BigDecimal usdcAvailable = availableByToken.get(usdcToken);
        if (usdcTotal != null && usdcAvailable == null) {
            throw new IOException("Missing Hyperliquid USDC maintenance availability");
        }
        if (usdcTotal != null && usdcTotal.signum() > 0) {
            if (usdcAvailable.signum() < 0 || usdcAvailable.compareTo(usdcTotal) > 0) {
                throw new IOException("Invalid Hyperliquid USDC maintenance availability range");
            }
            mmr = usdcTotal.subtract(usdcAvailable)
                    .divide(usdcTotal, 8, java.math.RoundingMode.HALF_UP);
        } else if (empty) {
            mmr = BigDecimal.ZERO.setScale(8);
        } else {
            throw new IOException("Unsupported Hyperliquid unified risk: missing or nonpositive USDC total");
        }
        wallets.add(adaptTradingMmrWallet(mmr));
        return wallets;
    }

    private static int unifiedTokenIndex(Object value) throws IOException {
        if (!(value instanceof Number)) {
            throw new IOException("Hyperliquid token index must be numeric");
        }
        try {
            int index = new BigDecimal(value.toString()).intValueExact();
            if (index < 0) {
                throw new IOException("Negative Hyperliquid token index");
            }
            return index;
        } catch (NumberFormatException | ArithmeticException invalid) {
            throw new IOException("Invalid Hyperliquid token index", invalid);
        }
    }

    private static BigDecimal unifiedDecimal(Object value) throws IOException {
        if (!(value instanceof String)) {
            throw new IOException("Hyperliquid unified amounts must be decimal strings");
        }
        try {
            return new BigDecimal((String) value);
        } catch (NumberFormatException invalid) {
            throw new IOException("Invalid Hyperliquid unified decimal", invalid);
        }
    }

    /** Namespace-safe position snapshots; unknown instruments inside this namespace fail closed. */
    public static Collection<OpenPosition> adaptOpenPositions(
            HyperliquidClearinghouseState state, HyperliquidMetadataLoader metadataLoader)
            throws IOException {
        if (state == null || state.getAssetPositions() == null) {
            throw new IOException("Missing Hyperliquid positions response");
        }
        List<OpenPosition> selected = new ArrayList<>();
        String dex = metadataLoader.getDex();
        for (HyperliquidAssetPosition position : state.getAssetPositions()) {
            if (position == null || position.getPosition() == null
                    || position.getPosition().getCoin() == null) {
                throw new IOException("Malformed Hyperliquid position");
            }
            String coin = position.getPosition().getCoin();
            if (dex.isEmpty() ? coin.indexOf(':') < 0 : coin.startsWith(dex + ":")) {
                selected.add(adaptOpenPosition(position, metadataLoader));
            }
        }
        return selected;
    }

    public static OpenPosition adaptOpenPosition(
            HyperliquidAssetPosition position, HyperliquidMetadataLoader metadataLoader)
            throws IOException {
        if (position == null || position.getPosition() == null) {
            throw new IOException("Missing Hyperliquid position");
        }
        Instrument instrument = adaptInstrument(position.getPosition().getCoin(), metadataLoader);
        return OpenPosition.Builder.from(adaptOpenPosition(position)).instrument(instrument).build();
    }

    /**
     * Adapt Hyperliquid asset positions to XChange OpenPositions.
     *
     * @param state The Hyperliquid clearinghouse state
     * @return Collection of XChange OpenPositions
     */
    public static Collection<OpenPosition> adaptOpenPositions(HyperliquidClearinghouseState state) {
        if (state == null || state.getAssetPositions() == null) {
            return Collections.emptyList();
        }

        return state.getAssetPositions().stream()
                .map(HyperliquidAdapters::adaptOpenPosition)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    /**
     * Adapt a single Hyperliquid asset position to XChange OpenPosition.
     *
     * @param assetPosition The Hyperliquid asset position
     * @return XChange OpenPosition
     */
    public static OpenPosition adaptOpenPosition(HyperliquidAssetPosition assetPosition) {
        if (assetPosition == null || assetPosition.getPosition() == null) {
            return null;
        }

        HyperliquidPositionData pos = assetPosition.getPosition();

        // Parse size - negative means short, positive means long
        BigDecimal size = new BigDecimal(pos.getSzi());
        OpenPosition.Type type = size.compareTo(BigDecimal.ZERO) >= 0
                ? OpenPosition.Type.LONG
                : OpenPosition.Type.SHORT;

        // Convert coin to instrument
        Instrument instrument = adaptInstrument(pos.getCoin());

        // Parse other fields
        BigDecimal entryPrice = pos.getEntryPx() != null ? new BigDecimal(pos.getEntryPx()) : null;
        BigDecimal liquidationPrice = pos.getLiquidationPx() != null ? new BigDecimal(pos.getLiquidationPx()) : null;
        BigDecimal unrealizedPnl = pos.getUnrealizedPnl() != null ? new BigDecimal(pos.getUnrealizedPnl()) : null;
        BigDecimal notionalValue = pos.getPositionValue() != null ? new BigDecimal(pos.getPositionValue()) : null;



        return new OpenPosition.Builder()
                .instrument(instrument)
                .type(type)
                .size(type.equals(OpenPosition.Type.SHORT)?size.abs().negate() : size.abs())
                .price(entryPrice)
                .liquidationPrice(liquidationPrice)
                .notionalValue(type.equals(OpenPosition.Type.SHORT) ? notionalValue.abs().negate() : notionalValue.abs())
                .unRealisedPnl(unrealizedPnl)
                .build();
    }

}
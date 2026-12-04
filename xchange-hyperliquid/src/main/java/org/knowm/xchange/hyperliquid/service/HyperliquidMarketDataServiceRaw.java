package org.knowm.xchange.hyperliquid.service;

import org.knowm.xchange.hyperliquid.HyperliquidExchange;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidAllMids;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidL2Book;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidCandleSnapshot;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Comparator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidTrade;

/**
 * Raw implementation of market data service for Hyperliquid
 * Provides direct access to Hyperliquid API responses
 */
public class HyperliquidMarketDataServiceRaw extends HyperliquidBaseService {

    public HyperliquidMarketDataServiceRaw(HyperliquidExchange exchange) {
        super(exchange);
    }

    /**
     * Get mid prices for all coins using allMids API
     */
    public HyperliquidAllMids getAllMids() throws IOException {
        Map<String, Object> request = new HashMap<>();
        request.put("type", "allMids");
        request.put("dex", metadataLoader.getDex());

        return hyperliquid.getAllMids("application/json",request);
    }

    /**
     * Get L2 order book for a specific coin
     */
    public HyperliquidL2Book getL2Book(String coin, Integer nSigFigs) throws IOException {
        Map<String, Object> request = new HashMap<>();
        String wireCoin = metadataLoader.getWireCoin(coin);
        request.put("type", "l2Book");
        request.put("coin", wireCoin);
        if (nSigFigs != null) {
            request.put("nSigFigs", nSigFigs);
        }
        
        HyperliquidL2Book book = hyperliquid.getL2Book("application/json", request);
        if (book == null || !wireCoin.equals(book.getCoin())) {
            throw new IOException("Order book response differs from requested Hyperliquid coin");
        }
        return book;
    }

    /** Public recent executions. Empty success is distinct from transport or malformed data. */
    public List<HyperliquidTrade> getRecentTrades(String wireCoin) throws IOException {
        String selectedCoin = metadataLoader.getWireCoin(wireCoin);
        Map<String, Object> request = new HashMap<>();
        request.put("type", "recentTrades");
        request.put("coin", selectedCoin);
        Object response = hyperliquidInfo.queryPublic("application/json", request);
        if (!(response instanceof List)) {
            throw new IOException("Invalid Hyperliquid recentTrades response");
        }
        ObjectMapper mapper = new ObjectMapper()
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        final List<HyperliquidTrade> trades;
        try {
            trades = mapper.convertValue(response,
                    mapper.getTypeFactory().constructCollectionType(List.class, HyperliquidTrade.class));
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid Hyperliquid recentTrades payload", failure);
        }
        for (HyperliquidTrade trade : trades) {
            if (trade == null || !selectedCoin.equals(trade.getCoin())
                    || trade.getSide() == null || trade.getTid() == null || trade.getTid() < 0
                    || trade.getTime() == null || trade.getTime() < 0
                    || trade.getPrice() == null || trade.getPrice().signum() <= 0
                    || trade.getSize() == null || trade.getSize().signum() <= 0) {
                throw new IOException("Invalid or foreign Hyperliquid recent trade");
            }
        }
        trades.sort(Comparator.comparing(HyperliquidTrade::getTime)
                .thenComparing(HyperliquidTrade::getTid));
        return trades;
    }

    /**
     * Get candlestick data for a specific coin and interval
     */
    public HyperliquidCandleSnapshot getCandleSnapshot(String coin, String interval, Long startTime, Long endTime) throws IOException {
        if (interval == null || interval.trim().isEmpty() || startTime == null || endTime == null || endTime <= startTime) {
            throw new IllegalArgumentException("Hyperliquid candleSnapshot requires a valid interval and startTime < endTime");
        }
        Map<String, Object> request = new HashMap<>();
        request.put("type", "candleSnapshot");
        Map<String, Object> req = new HashMap<>();
        req.put("coin", metadataLoader.getWireCoin(coin));
        req.put("interval", interval);
        req.put("startTime", startTime);
        req.put("endTime", endTime);
        request.put("req", req);

        return hyperliquid.getCandleSnapshot("application/json", request);
    }
}
package org.knowm.xchange.hyperliquid.service;

import org.knowm.xchange.dto.marketdata.CandleStickData;
import org.knowm.xchange.dto.marketdata.OrderBook;
import org.knowm.xchange.dto.marketdata.Ticker;
import org.knowm.xchange.dto.marketdata.Trades;
import org.knowm.xchange.exceptions.NotYetImplementedForExchangeException;
import org.knowm.xchange.hyperliquid.HyperliquidAdapters;
import org.knowm.xchange.hyperliquid.HyperliquidExchange;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidAllMids;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidL2Book;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidCandleSnapshot;
import org.knowm.xchange.instrument.Instrument;
import org.knowm.xchange.service.marketdata.MarketDataService;
import org.knowm.xchange.service.trade.params.CandleStickDataParams;
import org.knowm.xchange.service.trade.params.DefaultCandleStickParam;

import java.io.IOException;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * Implementation of the market data service for Hyperliquid
 *
 * <ul>
 *   <li>Provides access to various market data values
 * </ul>
 */
public class HyperliquidMarketDataService extends HyperliquidMarketDataServiceRaw
    implements MarketDataService {

  private static final Map<Long, String> CANDLE_INTERVALS = createCandleIntervals();

  private static Map<Long, String> createCandleIntervals() {
    Map<Long, String> intervals = new HashMap<>();
    intervals.put(60L, "1m");
    intervals.put(180L, "3m");
    intervals.put(300L, "5m");
    intervals.put(900L, "15m");
    intervals.put(1800L, "30m");
    intervals.put(3600L, "1h");
    intervals.put(7200L, "2h");
    intervals.put(14400L, "4h");
    intervals.put(28800L, "8h");
    intervals.put(43200L, "12h");
    intervals.put(86400L, "1d");
    intervals.put(259200L, "3d");
    intervals.put(604800L, "1w");
    return java.util.Collections.unmodifiableMap(intervals);
  }

  /**
   * Constructor
   *
   * @param exchange
   */
  public HyperliquidMarketDataService(HyperliquidExchange exchange) {
    super(exchange);
  }

  @Override
  public Ticker getTicker(Instrument instrument, Object... args) throws IOException {
    String coin = HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
    HyperliquidAllMids allMids = getAllMids();
    java.math.BigDecimal mid = allMids.getValue(coin);
    return mid == null ? null : new Ticker.Builder()
        .instrument(instrument).last(mid).timestamp(new Date()).build();
  }

  @Override
  public OrderBook getOrderBook(Instrument instrument, Object... args) throws IOException {
    String coin = HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
    HyperliquidL2Book l2Book = getL2Book(coin, null);
    return HyperliquidAdapters.adaptOrderBook(l2Book,instrument);
  }

  @Override
  public CandleStickData getCandleStickData(Instrument instrument, CandleStickDataParams params) throws IOException {
    if (!(params instanceof DefaultCandleStickParam)) {
      throw new NotYetImplementedForExchangeException("Hyperliquid requires DefaultCandleStickParam");
    }
    DefaultCandleStickParam candleParam = (DefaultCandleStickParam) params;
    if (candleParam.getStartDate() == null || candleParam.getEndDate() == null
        || !candleParam.getEndDate().after(candleParam.getStartDate())) {
      throw new IllegalArgumentException("Hyperliquid candle window requires startDate < endDate");
    }
    String coin = HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
    String interval = determineHyperliquidInterval(candleParam);
    long startTime = candleParam.getStartDate().getTime();
    long endTime = candleParam.getEndDate().getTime();

    HyperliquidCandleSnapshot candleSnapshot = getCandleSnapshot(coin, interval, startTime, endTime);
    validateCandleSnapshot(candleSnapshot, coin, interval, startTime, endTime);
    return HyperliquidAdapters.adaptCandleStickData(candleSnapshot, instrument);
  }

  @Override
  public Trades getTrades(Instrument instrument, Object... args) throws IOException {
    String coin = HyperliquidAdapters.adaptInstrumentToCoin(instrument, metadataLoader);
    return HyperliquidAdapters.adaptTrades(getRecentTrades(coin), instrument);
  }

  private String determineHyperliquidInterval(DefaultCandleStickParam params) {
    String interval = CANDLE_INTERVALS.get(params.getPeriodInSecs());
    if (interval == null) {
      throw new NotYetImplementedForExchangeException(
          "Unsupported Hyperliquid candle interval in seconds: " + params.getPeriodInSecs());
    }
    return interval;
  }

  private void validateCandleSnapshot(
      HyperliquidCandleSnapshot snapshot, String wireCoin, String interval,
      long startTime, long endTime) throws IOException {
    if (snapshot == null) {
      throw new IOException("Hyperliquid returned no candle response for " + wireCoin);
    }
    long previous = Long.MIN_VALUE;
    for (HyperliquidCandleSnapshot.Candle candle : snapshot.getCandles()) {
      if (candle.getTimestamp() == null || candle.getOpen() == null || candle.getHigh() == null
          || candle.getLow() == null || candle.getClose() == null || candle.getVolume() == null) {
        throw new IOException("Hyperliquid returned an incomplete candle for " + wireCoin);
      }
      if (candle.getSymbol() != null && !wireCoin.equals(candle.getSymbol())) {
        throw new IOException("Hyperliquid candle response differs from requested coin " + wireCoin);
      }
      if (candle.getInterval() != null && !interval.equals(candle.getInterval())) {
        throw new IOException("Hyperliquid candle response differs from requested interval " + interval);
      }
      if (candle.getTimestamp() < previous || candle.getTimestamp() > endTime) {
        throw new IOException("Hyperliquid candle timestamps are not ordered or exceed the requested window");
      }
      if (candle.getTimestamp() < startTime - 86400000L) {
        throw new IOException("Hyperliquid candle response starts outside the requested window");
      }
      previous = candle.getTimestamp();
    }
  }

  // Expose raw methods for advanced usage
  public HyperliquidAllMids getHyperliquidAllMids() throws IOException {
    return getAllMids();
  }

  public HyperliquidL2Book getHyperliquidL2Book(String coin, Integer nSigFigs) throws IOException {
    return getL2Book(coin, nSigFigs);
  }

  public HyperliquidCandleSnapshot getHyperliquidCandleSnapshot(String coin, String interval, Long startTime, Long endTime) throws IOException {
    return getCandleSnapshot(coin, interval, startTime, endTime);
  }
}
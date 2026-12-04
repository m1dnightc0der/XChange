package org.knowm.xchange.hyperliquid.dto.marketdata;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Wire response from Hyperliquid's candleSnapshot endpoint. */
public class HyperliquidCandleSnapshot {

  private final List<Candle> candles;

  /** Hyperliquid returns an array of row objects, not a column-oriented object. */
  @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
  public HyperliquidCandleSnapshot(List<Candle> candles) {
    this.candles = candles == null ? new ArrayList<>() : new ArrayList<>(candles);
  }

  public HyperliquidCandleSnapshot() {
    this(Collections.emptyList());
  }

  public List<Long> getTimestamps() {
    return candles.stream().map(Candle::getTimestamp).collect(java.util.stream.Collectors.toList());
  }

  public List<BigDecimal> getOpens() {
    return candles.stream().map(Candle::getOpen).collect(java.util.stream.Collectors.toList());
  }

  public List<BigDecimal> getHighs() {
    return candles.stream().map(Candle::getHigh).collect(java.util.stream.Collectors.toList());
  }

  public List<BigDecimal> getLows() {
    return candles.stream().map(Candle::getLow).collect(java.util.stream.Collectors.toList());
  }

  public List<BigDecimal> getCloses() {
    return candles.stream().map(Candle::getClose).collect(java.util.stream.Collectors.toList());
  }

  public List<BigDecimal> getVolumes() {
    return candles.stream().map(Candle::getVolume).collect(java.util.stream.Collectors.toList());
  }

  public List<Candle> getCandles() {
    return Collections.unmodifiableList(candles);
  }

  /** A single Hyperliquid candle row. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Candle {
    private final Long timestamp;
    private final String symbol;
    private final String interval;
    private final BigDecimal open;
    private final BigDecimal high;
    private final BigDecimal low;
    private final BigDecimal close;
    private final BigDecimal volume;

    @JsonCreator
    public Candle(
        @JsonProperty("t") Long timestamp,
        @JsonProperty("s") String symbol,
        @JsonProperty("i") String interval,
        @JsonProperty("o") BigDecimal open,
        @JsonProperty("h") BigDecimal high,
        @JsonProperty("l") BigDecimal low,
        @JsonProperty("c") BigDecimal close,
        @JsonProperty("v") BigDecimal volume) {
      this.timestamp = timestamp;
      this.symbol = symbol;
      this.interval = interval;
      this.open = open;
      this.high = high;
      this.low = low;
      this.close = close;
      this.volume = volume;
    }

    public Long getTimestamp() {
      return timestamp;
    }

    public String getSymbol() {
      return symbol;
    }

    public String getInterval() {
      return interval;
    }

    public BigDecimal getOpen() {
      return open;
    }

    public BigDecimal getHigh() {
      return high;
    }

    public BigDecimal getLow() {
      return low;
    }

    public BigDecimal getClose() {
      return close;
    }

    public BigDecimal getVolume() {
      return volume;
    }
  }
}

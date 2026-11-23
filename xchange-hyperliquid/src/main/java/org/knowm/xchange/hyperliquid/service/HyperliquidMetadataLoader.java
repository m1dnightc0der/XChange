package org.knowm.xchange.hyperliquid.service;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.knowm.xchange.currency.Currency;
import org.knowm.xchange.hyperliquid.HyperliquidInfo;
import org.knowm.xchange.hyperliquid.dto.marketdata.HyperliquidMeta;

/** Exchange-instance-local, lazily loaded perpetual identity and asset-index mappings. */
public class HyperliquidMetadataLoader {
  private final HyperliquidInfo hyperliquidInfo;
  private final String dex;
  private Currency collateralCurrency;
  private final Map<String, Integer> coinToAsset = new ConcurrentHashMap<>();
  private final Map<String, Integer> coinToSzDecimals = new ConcurrentHashMap<>();
  private final Map<String, String> nameToCoin = new ConcurrentHashMap<>();
  private volatile boolean metadataLoaded = false;

  /** Preserve the original native-perpetual constructor. */
  public HyperliquidMetadataLoader(HyperliquidInfo hyperliquidInfo) {
    this(hyperliquidInfo, null);
  }

  /** Null and empty select native; nonempty selectors are exact metadata names. */
  public HyperliquidMetadataLoader(HyperliquidInfo hyperliquidInfo, String dex) {
    this.hyperliquidInfo = Objects.requireNonNull(hyperliquidInfo, "hyperliquidInfo");
    this.dex = dex == null ? "" : dex;
  }

  /** Validate a complete response before publishing any mappings. Failed loads can be retried. */
  public void loadMetadata() throws IOException {
    if (metadataLoaded) {
      return;
    }
    synchronized (this) {
      if (metadataLoaded) {
        return;
      }
      Map<String, Object> request = new LinkedHashMap<>();
      request.put("type", "meta");
      request.put("dex", dex);
      HyperliquidMeta meta = hyperliquidInfo.getMeta("application/json", request);
      if (meta == null || meta.getUniverse() == null) {
        throw new IOException("Missing Hyperliquid perpetual universe");
      }

      int offset = 0;
      Currency collateral = Currency.getInstance("USDC");
      if (!dex.isEmpty()) {
        request = new LinkedHashMap<>();
        request.put("type", "perpDexs");
        Object response = hyperliquidInfo.queryPublic("application/json", request);
        if (!(response instanceof List<?>)) {
          throw new IOException("Invalid Hyperliquid perpDexs response");
        }
        List<?> dexs = (List<?>) response;
        if (dexs.isEmpty() || dexs.get(0) != null) {
          throw new IOException("Missing native perpetual DEX placeholder");
        }
        Set<String> names = new HashSet<>();
        int selected = -1;
        for (int i = 0; i < dexs.size(); i++) {
          Object entry = dexs.get(i);
          // Unavailable entries still occupy an asset-ID namespace.
          if (entry == null) {
            continue;
          }
          Object name = entry instanceof Map<?, ?> ? ((Map<?, ?>) entry).get("name") : null;
          if (!(name instanceof String) || ((String) name).isEmpty()
              || !((String) name).matches("[^\\s:/]+")
              || !names.add(((String) name).toUpperCase(Locale.ROOT))) {
            throw new IOException("Malformed or ambiguous Hyperliquid DEX name");
          }
          if (dex.equals(name)) {
            selected = i;
          }
        }
        if (selected < 0) {
          throw new IllegalArgumentException("Unknown Hyperliquid DEX: " + dex);
        }
        long assetOffset = 100000L + selected * 10000L;
        if (assetOffset > Integer.MAX_VALUE - 9999L || meta.getUniverse().size() > 10000) {
          throw new IOException("Hyperliquid DEX asset namespace overflow");
        }
        offset = (int) assetOffset;

        Integer collateralToken = meta.getCollateralToken();
        if (collateralToken == null || collateralToken < 0) {
          throw new IOException("Missing or invalid Hyperliquid DEX collateral token");
        }
        request = new LinkedHashMap<>();
        request.put("type", "spotMeta");
        Object spot = hyperliquidInfo.queryPublic("application/json", request);
        Object tokens = spot instanceof Map<?, ?> ? ((Map<?, ?>) spot).get("tokens") : null;
        if (!(tokens instanceof List<?>)) {
          throw new IOException("Missing Hyperliquid spot tokens for collateral resolution");
        }
        Set<Integer> tokenIndices = new HashSet<>();
        collateral = null;
        for (Object token : (List<?>) tokens) {
          if (!(token instanceof Map<?, ?>)) {
            throw new IOException("Malformed Hyperliquid collateral token");
          }
          Map<?, ?> fields = (Map<?, ?>) token;
          Object index = fields.get("index");
          Object name = fields.get("name");
          if (!(index instanceof Number) || !(name instanceof String)
              || !((String) name).matches("[^\\s:/]+")) {
            throw new IOException("Malformed Hyperliquid collateral token identity");
          }
          int tokenIndex;
          try {
            tokenIndex = new BigDecimal(index.toString()).intValueExact();
          } catch (ArithmeticException | NumberFormatException invalidIndex) {
            throw new IOException("Invalid Hyperliquid collateral token index", invalidIndex);
          }
          if (tokenIndex < 0 || !tokenIndices.add(tokenIndex)) {
            throw new IOException("Ambiguous Hyperliquid collateral token index");
          }
          if (tokenIndex == collateralToken) {
            collateral = Currency.getInstance((String) name);
          }
        }
        if (collateral == null) {
          throw new IOException("Unknown Hyperliquid DEX collateral token");
        }
      }

      Map<String, Integer> assets = new LinkedHashMap<>();
      Map<String, Integer> sizeDecimals = new LinkedHashMap<>();
      Map<String, String> localNames = new LinkedHashMap<>();
      List<HyperliquidMeta.AssetInfo> universe = meta.getUniverse();
      for (int i = 0; i < universe.size(); i++) {
        HyperliquidMeta.AssetInfo asset = universe.get(i);
        String name = asset == null ? null : asset.getName();
        if (name == null || !name.matches("[^\\s/]+")
            || (dex.isEmpty() ? name.contains(":")
                : !name.startsWith(dex + ":") || name.length() == dex.length() + 1
                    || name.indexOf(':', dex.length() + 1) >= 0)) {
          throw new IOException("Invalid or foreign Hyperliquid perpetual identity");
        }
        if (localNames.putIfAbsent(name.toUpperCase(Locale.ROOT), name) != null) {
          throw new IOException("Duplicate or case-colliding Hyperliquid perpetual identity");
        }
        int szDecimals = asset.getSzDecimals();
        if (szDecimals < 0 || szDecimals > 6) {
          throw new IOException("Invalid Hyperliquid perpetual size precision");
        }
        // Never sort/filter unavailable or delisted slots before assigning asset IDs.
        assets.put(name, offset + i);
        sizeDecimals.put(name, szDecimals);
      }
      coinToAsset.putAll(assets);
      coinToSzDecimals.putAll(sizeDecimals);
      nameToCoin.putAll(localNames);
      collateralCurrency = collateral;
      metadataLoaded = true;
    }
  }

  public int getAssetIndex(String name) throws IOException {
    return coinToAsset.get(getWireCoin(name));
  }

  /** Quantity precision from the same completely validated universe as the asset identity. */
  public int getSzDecimals(String name) throws IOException {
    return coinToSzDecimals.get(getWireCoin(name));
  }

  /** Resolve Currency-normalized local identity to the exact case-sensitive wire coin. */
  public String getWireCoin(String name) throws IOException {
    loadMetadata();
    String coin = name == null ? null : nameToCoin.get(name.toUpperCase(Locale.ROOT));
    if (coin == null) {
      throw new IllegalArgumentException("Unknown coin in selected Hyperliquid DEX: " + name);
    }
    return coin;
  }

  public String getDex() {
    return dex;
  }

  public Currency getCollateralCurrency() throws IOException {
    loadMetadata();
    return collateralCurrency;
  }

  public boolean isMetadataLoaded() {
    return metadataLoaded;
  }

  /** A defensive snapshot; the same monitor prevents observing partial publication. */
  public synchronized Map<String, Integer> getCoinToAssetMap() {
    return new LinkedHashMap<>(coinToAsset);
  }
}

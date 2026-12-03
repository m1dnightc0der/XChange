package org.knowm.xchange.hyperliquid.service;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.knowm.xchange.client.ExchangeRestProxyBuilder;
import org.knowm.xchange.exceptions.ExchangeException;
import org.knowm.xchange.hyperliquid.Hyperliquid;
import org.knowm.xchange.hyperliquid.HyperliquidAuthenticated;
import org.knowm.xchange.hyperliquid.HyperliquidInfo;
import org.knowm.xchange.hyperliquid.HyperliquidExchange;
import org.knowm.xchange.service.BaseExchangeService;
import org.knowm.xchange.service.BaseService;

/**
 * Base service class for Hyperliquid API interactions
 */
public class HyperliquidBaseService extends BaseExchangeService<HyperliquidExchange>
    implements BaseService {

  protected final Hyperliquid hyperliquid;
  protected final HyperliquidInfo hyperliquidInfo;
  protected final HyperliquidAuthenticated hyperliquidAuthenticated;
  protected final HyperliquidAuth hyperliquidAuth;
  protected final HyperliquidMetadataLoader metadataLoader;

  /** Configured accounting mode; omission preserves independent manual collateral pools. */
  public String getMarginType() {
    Object marginType = exchange.getExchangeSpecification()
        .getExchangeSpecificParametersItem("margintype");
    if (marginType == null) {
      return "manual";
    }
    if (!(marginType instanceof String)
        || !("manual".equals(marginType) || "unified".equals(marginType)
            || "portfolio".equals(marginType))) {
      throw new IllegalArgumentException("Invalid Hyperliquid margintype");
    }
    return (String) marginType;
  }

  public void validateAccountMode(String owner) throws IOException {
    validateAccountMode(hyperliquidInfo, getMarginType(), owner);
  }

  /** Validate only: this method never changes the owner's exchange account mode. */
  public static void validateAccountMode(
      HyperliquidInfo infoClient, String marginType, String owner) throws IOException {
    String expected;
    if (marginType == null || "manual".equals(marginType)) {
      expected = "disabled";
    } else if ("unified".equals(marginType)) {
      expected = "unifiedAccount";
    } else {
      throw new IOException("Unsupported Hyperliquid margintype for account abstraction");
    }
    if (owner == null || owner.trim().isEmpty()) {
      throw new IllegalStateException("Wallet address not configured");
    }
    if (infoClient == null) {
      throw new IOException("Cannot validate Hyperliquid account abstraction without info client");
    }
    Map<String, Object> request = new LinkedHashMap<>();
    request.put("type", "userAbstraction");
    request.put("user", owner);
    if (!expected.equals(infoClient.queryPublic("application/json", request))) {
      throw new IOException("Unsupported, mismatched or unresolved Hyperliquid account abstraction");
    }
  }

  /**
   * Constructor
   *
   * @param exchange
   */
  public HyperliquidBaseService(HyperliquidExchange exchange) {
    super(exchange);
    
    // Public API
    hyperliquid =
        ExchangeRestProxyBuilder.forInterface(Hyperliquid.class, exchange.getExchangeSpecification())
            .build();
    
    // Info API (public info queries)
    hyperliquidInfo = ExchangeRestProxyBuilder.forInterface(
        HyperliquidInfo.class, 
        exchange.getExchangeSpecification())
        .build();
    
    Object dex = exchange.getExchangeSpecification().getExchangeSpecificParametersItem("dex");
    if (dex != null && !(dex instanceof String)) {
      throw new IllegalArgumentException("Hyperliquid dex must be a string or null");
    }
    metadataLoader = new HyperliquidMetadataLoader(hyperliquidInfo, (String) dex);
    try {
      metadataLoader.loadMetadata();
    } catch (IOException e) {
      throw new ExchangeException("Could not initialize Hyperliquid metadata", e);
    }

    // Authenticated Exchange API 
    hyperliquidAuthenticated = ExchangeRestProxyBuilder.forInterface(
        HyperliquidAuthenticated.class, 
        exchange.getExchangeSpecification())
        .build();
        
    // Authentication handler
    hyperliquidAuth = HyperliquidAuth.createHyperliquidAuth(
        exchange.getExchangeSpecification().getSecretKey(),
        exchange.getNonceFactory(),
        exchange.getExchangeSpecification().getExchangeSpecificParametersItem("Use_Sandbox") != null && ((Boolean) exchange.getExchangeSpecification().getExchangeSpecificParametersItem("Use_Sandbox") )?
            false : true,
        (String) exchange.getExchangeSpecification().getExchangeSpecificParametersItem("vault"), (String) exchange.getExchangeSpecification().getExchangeSpecificParametersItem("wallet")
    );
  }
}
package org.knowm.xchange.hyperliquid.service;

import org.knowm.xchange.dto.account.AccountInfo;
import org.knowm.xchange.dto.account.Wallet;
import org.knowm.xchange.hyperliquid.HyperliquidAdapters;
import org.knowm.xchange.hyperliquid.HyperliquidExchange;
import org.knowm.xchange.hyperliquid.dto.account.HyperliquidClearinghouseState;
import org.knowm.xchange.service.account.AccountService;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import org.knowm.xchange.currency.Currency;
import java.util.Date;

/**
 * Account service implementation for Hyperliquid exchange.
 * Provides account information including wallet balance and margin status.
 *
 * Note: Open positions are available via TradeService.getOpenPositions()
 */
public class HyperliquidAccountService extends HyperliquidAccountServiceRaw implements AccountService {

    public HyperliquidAccountService(HyperliquidExchange exchange) {
        super(exchange);
    }

    /**
     * Get account information including wallet balance and margin status.
     * Uses the configured wallet address from exchange specification.
     *
     * Note: Use TradeService.getOpenPositions() to retrieve open positions.
     *
     * @return AccountInfo containing wallet information
     * @throws IOException if an I/O error occurs
     */
    @Override
    public AccountInfo getAccountInfo() throws IOException {
        Object vault = exchange.getExchangeSpecification().getExchangeSpecificParametersItem("vault");
        String owner = (String) (vault != null ? vault
                : exchange.getExchangeSpecification().getExchangeSpecificParametersItem("wallet"));
        return getAccountInfo(owner);
    }

    /**
     * Get account information for a specific wallet address.
     *
     * Note: Use TradeService.getOpenPositions() to retrieve open positions.
     *
     * @param walletAddress The wallet address to query
     * @return AccountInfo containing wallet information
     * @throws IOException if an I/O error occurs
     */
    public AccountInfo getAccountInfo(String walletAddress) throws IOException {
        if ("unified".equals(getMarginType())) {
            return getUnifiedAccountInfo(walletAddress);
        }
        HyperliquidClearinghouseState state = getClearinghouseState(walletAddress);
        Currency collateral = metadataLoader.getCollateralCurrency();
        String walletId = "hyperliquid:" + walletAddress.toLowerCase(Locale.ROOT) + ":perp:"
                + (metadataLoader.getDex().isEmpty() ? "native" : metadataLoader.getDex())
                + ":" + collateral.getCurrencyCode();
        Wallet wallet;
        try {
            // Keep the legacy native USD balance convention, but identify the actual USDC pool.
            wallet = HyperliquidAdapters.adaptWallet(state,
                    metadataLoader.getDex().isEmpty() ? Currency.USD : collateral, walletId);
        } catch (IllegalArgumentException exception) {
            throw new IOException("Malformed Hyperliquid account balance response", exception);
        }
        Date timestamp = state.getTime() != null ? new Date(state.getTime()) : new Date();
        return new AccountInfo(timestamp, wallet,
                HyperliquidAdapters.adaptTradingMmrWallet(wallet.getMmr()));
    }

    private AccountInfo getUnifiedAccountInfo(String owner) throws IOException {
        Object spotState = getSpotClearinghouseState(owner);
        Object spotMeta = hyperliquidInfo.queryPublic("application/json",
                Collections.singletonMap("type", "spotMeta"));
        String environment = Boolean.TRUE.equals(exchange.getExchangeSpecification()
                .getExchangeSpecificParametersItem(HyperliquidExchange.USE_SANDBOX))
                ? "testnet" : "mainnet";
        List<Wallet> wallets = HyperliquidAdapters.adaptUnifiedWallets(
                spotState, spotMeta, owner, environment);
        return new AccountInfo(new Date(), wallets.toArray(new Wallet[0]));
    }
}

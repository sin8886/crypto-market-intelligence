package com.crypto;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.List;
import java.util.Objects;

/** Canonical exact-decimal formulas used by the market metrics job. */
final class MetricFormulas {
    private static final MathContext RATIO_CONTEXT = MathContext.DECIMAL128;

    private MetricFormulas() {}

    static BigDecimal quoteVolume(BigDecimal price, BigDecimal baseQuantity) {
        requirePositive(price, "price");
        requirePositive(baseQuantity, "base quantity");
        return price.multiply(baseQuantity);
    }

    static BigDecimal delta(BigDecimal buyAggressorQuantity, BigDecimal sellAggressorQuantity) {
        requireNonnegative(buyAggressorQuantity, "buy aggressor quantity");
        requireNonnegative(sellAggressorQuantity, "sell aggressor quantity");
        return buyAggressorQuantity.subtract(sellAggressorQuantity);
    }

    static BigDecimal correctedCvd(
            BigDecimal currentCvd, BigDecimal priorWindowDelta, BigDecimal correctedWindowDelta) {
        Objects.requireNonNull(currentCvd, "current CVD");
        Objects.requireNonNull(priorWindowDelta, "prior window delta");
        Objects.requireNonNull(correctedWindowDelta, "corrected window delta");
        return currentCvd.subtract(priorWindowDelta).add(correctedWindowDelta);
    }

    static BigDecimal spread(BigDecimal bestBid, BigDecimal bestAsk) {
        requirePositive(bestBid, "best bid");
        requirePositive(bestAsk, "best ask");
        if (bestAsk.compareTo(bestBid) <= 0) {
            throw new IllegalArgumentException("best ask must be above best bid");
        }
        return bestAsk.subtract(bestBid);
    }

    static BigDecimal midPrice(BigDecimal bestBid, BigDecimal bestAsk) {
        requirePositive(bestBid, "best bid");
        requirePositive(bestAsk, "best ask");
        if (bestAsk.compareTo(bestBid) <= 0) {
            throw new IllegalArgumentException("best ask must be above best bid");
        }
        return fitStorageScale(bestBid.add(bestAsk).divide(BigDecimal.valueOf(2)));
    }

    static BigDecimal topDepth(List<BigDecimal> quantities, int levelLimit) {
        if (levelLimit <= 0) {
            throw new IllegalArgumentException("level limit must be positive");
        }
        BigDecimal total = BigDecimal.ZERO;
        for (BigDecimal quantity : quantities.stream().limit(levelLimit).toList()) {
            requirePositive(quantity, "book quantity");
            total = total.add(quantity);
        }
        return total;
    }

    static BigDecimal depthImbalance(BigDecimal bidDepth, BigDecimal askDepth) {
        requireNonnegative(bidDepth, "bid depth");
        requireNonnegative(askDepth, "ask depth");
        BigDecimal total = bidDepth.add(askDepth);
        if (total.signum() == 0) {
            return null;
        }
        return fitStorageScale(bidDepth.subtract(askDepth).divide(total, RATIO_CONTEXT));
    }

    static BigDecimal microprice(
            BigDecimal bestBid,
            BigDecimal bidQuantity,
            BigDecimal bestAsk,
            BigDecimal askQuantity) {
        requirePositive(bestBid, "best bid");
        requirePositive(bestAsk, "best ask");
        requireNonnegative(bidQuantity, "bid quantity");
        requireNonnegative(askQuantity, "ask quantity");
        if (bestAsk.compareTo(bestBid) <= 0) {
            throw new IllegalArgumentException("best ask must be above best bid");
        }
        BigDecimal totalQuantity = bidQuantity.add(askQuantity);
        if (totalQuantity.signum() == 0) {
            return null;
        }
        return fitStorageScale(bestAsk.multiply(bidQuantity)
                .add(bestBid.multiply(askQuantity))
                .divide(totalQuantity, RATIO_CONTEXT));
    }

    private static void requirePositive(BigDecimal value, String field) {
        Objects.requireNonNull(value, field);
        if (value.signum() <= 0) {
            throw new IllegalArgumentException(field + " must be positive");
        }
    }

    private static void requireNonnegative(BigDecimal value, String field) {
        Objects.requireNonNull(value, field);
        if (value.signum() < 0) {
            throw new IllegalArgumentException(field + " must be nonnegative");
        }
    }

    private static BigDecimal fitStorageScale(BigDecimal value) {
        return value.scale() > 38 ? value.setScale(38, RoundingMode.HALF_EVEN) : value;
    }
}

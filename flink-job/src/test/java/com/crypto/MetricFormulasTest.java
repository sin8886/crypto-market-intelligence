package com.crypto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class MetricFormulasTest {
    @Test
    void tradeNotionalDeltaAndCorrectionUseExactDecimalArithmetic() {
        assertDecimal("2.0000", MetricFormulas.quoteVolume(decimal("100.00"), decimal("0.02")));
        assertDecimal("0.01", MetricFormulas.delta(decimal("0.03"), decimal("0.02")));
        assertDecimal(
                "0.09",
                MetricFormulas.correctedCvd(decimal("0.07"), decimal("0.02"), decimal("0.04")));
    }

    @Test
    void bookBboAndDepthFormulasMatchContract() {
        assertDecimal("1.00", MetricFormulas.spread(decimal("100.00"), decimal("101.00")));
        assertDecimal("100.50", MetricFormulas.midPrice(decimal("100.00"), decimal("101.00")));
        assertDecimal("0.25", MetricFormulas.depthImbalance(decimal("5"), decimal("3")));
        assertDecimal(
                decimal("304").divide(decimal("3"), MathContext.DECIMAL128).toPlainString(),
                MetricFormulas.microprice(
                        decimal("100"), decimal("2"), decimal("102"), decimal("1")));

        List<BigDecimal> levels = new ArrayList<>();
        for (int quantity = 1; quantity <= 21; quantity++) {
            levels.add(decimal(Integer.toString(quantity)));
        }
        assertDecimal("210", MetricFormulas.topDepth(levels, 20));
    }

    @Test
    void undefinedRatiosReturnNullAndInvalidInputsFailClearly() {
        assertNull(MetricFormulas.depthImbalance(BigDecimal.ZERO, BigDecimal.ZERO));
        assertNull(MetricFormulas.microprice(
                decimal("100"), BigDecimal.ZERO, decimal("101"), BigDecimal.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> MetricFormulas.quoteVolume(decimal("100"), BigDecimal.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> MetricFormulas.spread(decimal("101"), decimal("100")));
        assertThrows(
                IllegalArgumentException.class,
                () -> MetricFormulas.topDepth(List.of(decimal("1")), 0));
    }

    @Test
    void fractionalBookMetricsFitClickHouseScaleWithHalfEvenRounding() {
        BigDecimal bid = decimal("0.00000000000000000000000000000000000001");
        BigDecimal ask = decimal("0.00000000000000000000000000000000000002");
        assertDecimal("0.00000000000000000000000000000000000002", MetricFormulas.midPrice(bid, ask));
        assertDecimal(
                "0.00000000000000000000000000000000000002",
                MetricFormulas.microprice(bid, decimal("1"), ask, decimal("1")));
    }

    private static BigDecimal decimal(String value) {
        return new BigDecimal(value);
    }

    private static void assertDecimal(String expected, BigDecimal actual) {
        assertEquals(0, decimal(expected).compareTo(actual));
    }
}

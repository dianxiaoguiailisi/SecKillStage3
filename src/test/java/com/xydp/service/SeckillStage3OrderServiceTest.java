package com.xydp.service;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeckillStage3OrderServiceTest {

    private final SeckillStage3OrderService service = new SeckillStage3OrderService();

    @Test
    void recognizesPolarDbConditionalRollbackAsDefiniteInsufficient() {
        SQLException cause = new SQLException("Inventory conditional hints didn't match with result");
        RuntimeException wrapped = new RuntimeException("inventory transaction failed", cause);

        assertTrue(service.isDefiniteBucketStockInsufficient(wrapped));
    }

    @Test
    void doesNotTreatConnectionFailureAsDefiniteInsufficient() {
        SQLException cause = new SQLException("Communications link failure");

        assertFalse(service.isDefiniteBucketStockInsufficient(cause));
    }
}

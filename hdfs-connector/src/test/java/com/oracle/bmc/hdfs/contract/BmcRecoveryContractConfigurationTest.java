/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.contract;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.GlobalConfigHolder;
import com.oracle.bmc.hdfs.store.BmcPropertyAccessor;
import org.apache.hadoop.conf.Configuration;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Verifies contract overlay wiring without credentials or Object Storage calls. */
public class BmcRecoveryContractConfigurationTest {
    private Configuration previousInjectedConfiguration;

    @Before
    public void injectEmptyConfiguration() {
        previousInjectedConfiguration = GlobalConfigHolder.getConf();
        // Exercise the normal contract constructors without loading or generating credentials.
        GlobalConfigHolder.setConf(new Configuration(false));
    }

    @After
    public void restoreInjectedConfiguration() {
        GlobalConfigHolder.setConf(previousInjectedConfiguration);
    }

    private BmcPropertyAccessor properties(BmcContract contract) {
        return new BmcPropertyAccessor(contract.getConf(), "");
    }

    private void assertReadRecovery(BmcPropertyAccessor properties) {
        assertEquals(Integer.valueOf(10), properties.asInteger().get(BmcProperties.READ_MAX_RETRIES));
        assertTrue(properties.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED));
        assertEquals(Long.valueOf(1000), properties.asLong().get(BmcProperties.READ_RETRY_DELAY_MILLIS));
        assertEquals(Long.valueOf(60000), properties.asLong().get(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS));
        assertEquals(Long.valueOf(1000), properties.asLong().get(BmcProperties.READ_RETRY_JITTER_MILLIS));
    }

    private void assertRequestRecovery(BmcPropertyAccessor properties) {
        assertTrue(properties.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertTrue(properties.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        assertTrue(properties.asBoolean().get(BmcProperties.OBJECT_STORAGE_CLIENT_CIRCUIT_BREAKER_ENABLED));
        assertEquals(Long.valueOf(300), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_IN_SECONDS));
        assertEquals(Long.valueOf(60), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_RESET_THRESHOLD_IN_SECONDS));
        assertEquals(Long.valueOf(1000), properties.asLong().get(BmcProperties.RETRY_JITTER_IN_MILLIS));
    }

    @Test
    public void defaultContractDoesNotEnableRecoveryOverlays() {
        BmcPropertyAccessor properties = properties(new BmcContract(new Configuration(false)));
        assertFalse(properties.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED));
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
    }

    @Test
    public void readRecoveryContractLoadsAllOverlayPropertiesAndKeepsRequestDefaults() {
        BmcContract contract = new BmcContract.ReadRecovery(new Configuration(false));
        BmcPropertyAccessor properties = properties(contract);
        assertReadRecovery(properties);
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        assertEquals(Long.valueOf(90), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_IN_SECONDS));
        assertEquals(Long.valueOf(16), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_RESET_THRESHOLD_IN_SECONDS));
        assertEquals(Long.valueOf(200), properties.asLong().get(BmcProperties.RETRY_JITTER_IN_MILLIS));
        assertTrue(contract.getConf().getBoolean("fs.contract.supports-seek", false));
    }

    @Test
    public void requestRecoveryContractLoadsAllOverlayPropertiesAndKeepsReadDefaults() {
        BmcContract contract = new BmcContract.RequestRecovery(new Configuration(false));
        BmcPropertyAccessor properties = properties(contract);
        assertRequestRecovery(properties);
        assertFalse(properties.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED));
        assertEquals(Integer.valueOf(10), properties.asInteger().get(BmcProperties.READ_MAX_RETRIES));
        assertEquals(Long.valueOf(3000), properties.asLong().get(BmcProperties.READ_RETRY_DELAY_MILLIS));
        assertEquals(Long.valueOf(30000), properties.asLong().get(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS));
        assertEquals(Long.valueOf(200), properties.asLong().get(BmcProperties.READ_RETRY_JITTER_MILLIS));
        assertTrue(contract.getConf().getBoolean("fs.contract.supports-seek", false));
    }

    @Test
    public void overlaysCanBeCombinedInEitherOrder() {
        BmcContract readFirst = new BmcContract.ReadRecovery(new Configuration(false));
        readFirst.getConf().addResource(BmcContract.RequestRecovery.CONTRACT_REQUEST_RECOVERY_XML);
        BmcContract requestFirst = new BmcContract.RequestRecovery(new Configuration(false));
        requestFirst.getConf().addResource(BmcContract.ReadRecovery.CONTRACT_READ_RECOVERY_XML);
        for (BmcContract contract : new BmcContract[] {readFirst, requestFirst}) {
            assertReadRecovery(properties(contract));
            assertRequestRecovery(properties(contract));
        }
    }

    @Test
    public void recoveryOverlaysDoNotLeakBetweenContracts() {
        assertReadRecovery(properties(new BmcContract.ReadRecovery(new Configuration(false))));
        assertRequestRecovery(properties(new BmcContract.RequestRecovery(new Configuration(false))));
        BmcPropertyAccessor defaults = properties(new BmcContract(new Configuration(false)));
        assertFalse(defaults.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED));
        assertFalse(defaults.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertFalse(defaults.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
    }
}

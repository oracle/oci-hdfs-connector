/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.contract.asyncio;

import com.oracle.bmc.hdfs.contract.BmcContract;
import com.oracle.bmc.hdfs.contract.TestBmcContractVectoredRead;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Runs the existing Hadoop/Parquet vectored contracts against the optional async backend. */
@RunWith(Parameterized.class)
public class TestAsyncIOBmcContractVectoredRead extends TestBmcContractVectoredRead {
    private static final Path TEST_PATH = new Path("/test-async-io-" + UUID.randomUUID());

    public TestAsyncIOBmcContractVectoredRead(String bufferType) {
        super(bufferType);
    }

    @Override
    protected AbstractFSContract createContract(Configuration conf) {
        BmcContract contract = new BmcContract.VectoredRead(conf) {
            @Override
            public Path getTestPath() {
                return TEST_PATH;
            }
        };
        contract.getConf().addResource("contract/oci-asyncio.xml");
        return contract;
    }
}

/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.contract;

import com.oracle.bmc.hdfs.GlobalConfigHolder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.contract.AbstractBondedFSContract;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class BmcContract extends AbstractBondedFSContract {
    public static final String CONTRACT_XML = "contract/oci.xml";
    public static final String CREDENTIALS_XML = "contract/oci-credentials.xml";
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    public BmcContract(final Configuration conf) {
        super(conf);
        this.addConfResource(CONTRACT_XML);

        Configuration injected = GlobalConfigHolder.getConf();
        if (injected != null) {
            conf.addResource(injected);
        }
        else {
            this.addConfResource(CREDENTIALS_XML);
        }
    }

    /** Initialize credentials supplied by the test runner, if enabled. */
    public static void prepareCredentials() {
    }


    @Override
    public String getScheme() {
        return "oci";
    }

    public static class ReadRecovery extends BmcContract {
        public static final String CONTRACT_READ_RECOVERY_XML = "contract/oci-read-recovery.xml";

        public ReadRecovery(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_READ_RECOVERY_XML);
        }
    }

    public static class RequestRecovery extends BmcContract {
        public static final String CONTRACT_REQUEST_RECOVERY_XML = "contract/oci-request-recovery.xml";

        public RequestRecovery(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_REQUEST_RECOVERY_XML);
        }
    }

    public static class InMemory extends BmcContract {
        public static final String CONTRACT_IN_MEMORY_XML = "contract/oci-inmemory.xml";

        public InMemory(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_IN_MEMORY_XML);
        }
    }

    public static class MultipartInMemoryWrite extends BmcContract {
        public static final String CONTRACT_MULTIPART_IN_MEMORY_WRITE_XML =
                "contract/oci-multipartinmemorywrite.xml";

        public MultipartInMemoryWrite(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_MULTIPART_IN_MEMORY_WRITE_XML);
        }
    }

    public static class ReadAhead extends BmcContract {
        public static final String CONTRACT_READ_AHEAD_XML = "contract/oci-readahead.xml";

        public ReadAhead(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_READ_AHEAD_XML);
        }
    }

    public static class ParallelReadAhead extends BmcContract {
        public static final String CONTRACT_READ_AHEAD_XML = "contract/oci-parallelreadahead.xml";

        public ParallelReadAhead(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_READ_AHEAD_XML);
        }
    }

    public static class PayloadCaching extends BmcContract {
        public static final String CONTRACT_PAYLOAD_CACHING_XML = "contract/oci-payloadcaching.xml";

        public PayloadCaching(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_PAYLOAD_CACHING_XML);
        }
    }

    public static class ApacheClosingStrategy extends BmcContract {
        public static final String CONTRACT_APACHE_CLOSING_STRATEGY_XML =
                "contract/oci-apacheclosingstrategy.xml";

        public ApacheClosingStrategy(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_APACHE_CLOSING_STRATEGY_XML);
        }
    }

    public static class FilesystemCaching extends BmcContract {
        public static final String FILESYSTEM_CACHING_XML = "contract/oci-filesystemcaching.xml";

        public FilesystemCaching(Configuration conf) {
            super(conf);
            this.addConfResource(FILESYSTEM_CACHING_XML);
        }
    }

    public static class StatsMonitorStream extends BmcContract {
        public static final String STATS_MON_STREAM_XML = "contract/oci-statsmonitorstream.xml";

        public StatsMonitorStream(Configuration conf) {
            super(conf);
            this.addConfResource(STATS_MON_STREAM_XML);
        }
    }

    public static class ChecksumWrite extends BmcContract {
        public static final String CONTRACT_CHECKSUM_WRITE_XML =
                "contract/oci-checksumwrite.xml";

        public ChecksumWrite(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_CHECKSUM_WRITE_XML);
        }
    }

    public static class BatchDelete extends BmcContract {
        public static final String CONTRACT_BATCH_DELETE_XML =
                "contract/oci-batchdelete.xml";

        public BatchDelete(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_BATCH_DELETE_XML);
        }
    }

    /**
     * Contract for testing vectored read functionality.
     * Uses the BmcVectoredFSInputStream with configurable parameters.
     */
    public static class VectoredRead extends BmcContract {
        public static final String CONTRACT_VECTORED_READ_XML =
                "contract/oci-vectoredread.xml";
        private static final org.apache.hadoop.fs.Path TEST_PATH =
                new org.apache.hadoop.fs.Path(
                        "/test-vectored-read-" + UUID.randomUUID().toString());

        public VectoredRead(Configuration conf) {
            super(conf);
            this.addConfResource(CONTRACT_VECTORED_READ_XML);
        }

        /**
         * Isolate live vectored-read objects from concurrent contract runs.
         * Hadoop's bonded contract otherwise hard-codes the shared path /test.
         */
        @Override
        public org.apache.hadoop.fs.Path getTestPath() {
            return TEST_PATH;
        }
    }
}

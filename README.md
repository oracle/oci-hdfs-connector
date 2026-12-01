# Oracle Cloud Infrastructure HDFS Connector for Object Storage

## About

oci-hdfs-connector provides the public HDFS connector that integrates with the Oracle Cloud Infrastructure Object Storage Service.

The project is open source and maintained by Oracle Corp. The home page for the project is [here](https://docs.cloud.oracle.com/Content/API/SDKDocs/hdfsconnector.htm).

## Installation

See [the documentation](https://docs.cloud.oracle.com/Content/API/SDKDocs/hdfsconnector.htm) for details.

## Examples

Examples can be found [here](https://github.com/oracle/oci-hdfs-connector/blob/master/hdfs-example/src/main/java/com/oracle/bmc/hadoop/example/SampleOracleBmcHadoopJob.java).

## Documentation

Full documentation, including prerequisites and installation and configuration instructions, can be found [here](https://docs.cloud.oracle.com/Content/API/SDKDocs/hdfsconnector.htm).

HDFS Connector provides support for delegation token configurator that injects a delegation token on every request. This can be done by setting the delegation token file path in an environment variable `OCI_DELEGATION_TOKEN_FILE` or by setting the Hadoop property `fs.oci.delegation.token.filepath`

API reference can be found [here](https://docs.cloud.oracle.com/tools/hdfs/latest/).

### Vectored reads and rollback

Built-in input streams enable native asynchronous vectored reads by default. Read-ahead
and in-memory buffering configure sequential reads; they do not disable native vectored
reads. To roll back to Hadoop's positioned-read fallback across all built-in read modes,
set `fs.oci.vectored.read.enabled=false` before creating the filesystem. Recreate existing
filesystem instances (or restart the job) for the setting to take effect. Bucket-specific
overrides use `fs.oci.vectored.read.enabled.<bucket>.<namespace>`.

With this setting disabled, the connector stops advertising native vectored IO and retains
the configured direct, in-memory, or read-ahead stream. Custom input stream classes keep
their own behavior and capabilities. Restore the default with
`fs.oci.vectored.read.enabled=true`.

### Optional async vectored IO

Enable the Netty range-GET transport for the built-in direct stream:

```properties
fs.oci.io.vectored.async.enabled=true
```

The async flag defaults to `false` and requires `fs.oci.vectored.read.enabled=true`.
With native vectored reads enabled, Hadoop 3.4's `FileRange` and `readVectored` APIs use
the connector's vectored implementation. With the async flag enabled and a supported transport,
the existing `BmcVectoredFSInputStream` dispatches its range GETs through Netty. Otherwise it
uses the OCI SDK. Both paths share validation, range merging, stream concurrency, and statistics.

Both transports publish non-empty range results through the shared `ForkJoinPool.commonPool()`, which
must have worker threads enabled. Completion callbacks can wait for other ranges through
`CompletableFuture.get()` or `join()`; these waits use managed blocking, including when the
common pool has one worker. Callbacks that perform other blocking work should use an async
continuation, such as `thenApplyAsync`, with an application-provided executor.

| Property | Default | Purpose |
| --- | --- | --- |
| `fs.oci.io.vectored.async.io.threads` | `2` | Netty event-loop threads. |
| `fs.oci.io.vectored.max.concurrency` | `4` | Datastore-wide concurrent range GETs (maximum 64). |
| `fs.oci.io.vectored.queue.capacity` | `64` | Datastore-wide pending range requests. |
| `fs.oci.io.vectored.max.inflight.bytes` | `268435456` | Active range byte budget; `0` disables the limit. |
| `fs.oci.vectored.active.range.reads` | `4` | Concurrent physical reads per stream, across all its batches; applies to SDK and Netty. |
| `fs.oci.vectored.read.min.seek.size` | `131072` | Merge gaps strictly smaller than this value; `0` disables merging. |
| `fs.oci.vectored.read.max.merged.size` | `2097152` | Largest merged range; both paths enforce the existing 100 MiB safety limit. |
| `fs.oci.vectored.read.max.ranges` | `1024` | Logical ranges per call. |
| `fs.oci.vectored.read.max.total.requested.bytes` | `1073741824` | Requested logical bytes per call. |
| `fs.oci.vectored.read.max.physical.reads` | `1024` | Physical range GETs per call. |

Netty is not selected for custom streams/clients, in-memory or read-ahead policies, HTTP
proxies, delegation tokens, or transport initialization failure. Built-in streams retain
the SDK vectored path when native vectored reads are enabled; custom streams retain
their own capabilities. Disabling native vectored reads uses Hadoop's positioned-read fallback.
Sequential reads retain their existing stream policy. Cancellation, `unbuffer`, stream close,
ETag pinning, bounded admission, and datastore shutdown are covered by the async tests.
Refreshable authentication providers receive one credential refresh after an HTTP 401;
the vectored stream schedules retryable GET failures without blocking its event-loop threads.
Request signing runs on bounded workers before channel acquisition, so credential refresh during
signing cannot block Netty event loops. The signing workers and their queue use the configured
async concurrency and queue limits. A read-retry count of `-1` retains unlimited retry attempts;
`0` disables retries, and cancellation or stream close still stops pending retries.
Existing SDK request and outer stream retry policies are unchanged. Async connection and byte
limits are shared across streams; they do not replace the per-stream active-range limit.
Async range-future delivery and user callbacks run off the Netty event loop and the dispatch executor.

Vectored batch counts and byte totals are emitted under their metric keys as sums across batches.
Active/pending request counts and active bytes are gauges using the latest recorded sample;
the pending-request high-water mark uses the maximum sample. These values are not exported as
request counts or latency averages. Existing elapsed-time metrics retain their latency aggregation.

The optional `contract/oci-asyncio.xml` overlay and `TestAsyncIOBmcContractVectoredRead`
exercise the Hadoop and Parquet vectored APIs with async enabled. Live contract tests require
the normal OCI test credentials. On Java 8:

```sh
mvn test -pl hdfs-connector -Dtest='BmcAsyncIOIntegrationTest,BmcVectoredFSInputStreamTest,OciNettyRangeGetTransportTest,BmcAsyncVectoredAdmissionControllerTest'
mvn test -pl hdfs-connector -Dtest=TestAsyncIOBmcContractVectoredRead
```

## Help

See the “Questions or Feedback?” section [here](https://docs.cloud.oracle.com/Content/API/SDKDocs/hdfsconnector.htm#questions).

## Version

The first three numbers of HDFS connector version represent the Hadoop version that the connector was compiled and tested against. The next three numbers are for the platform, major and minor versions respectively.
* Minor version is incremented when there are no breaking changes
* Major version is incremented when there are breaking changes which might affect some users
* Platform version is incremented when there are bigger important breaking changes which would affect many users

For example, in HDFS connector version `3.3.1.x.y.z`, `3.3.1` is for the Hadoop version being used and `x.y.z` refers to the {platform}.{major}.{minor} version of the HDFS connector.

## Build

Building HDFS connector relies on Maven artifacts that are provided by the Java SDK. To obtain the artifacts, you must [download the Java SDK](https://github.com/oracle/oci-java-sdk/) and build it locally. You can then build the HDFS connector.
 
Important: The Java SDK file version that you download from the [Oracle Releases page](https://github.com/oracle/oci-java-sdk/releases) must match the HDFS connector version, which you can find in the [hdfs-connector/pom.xml](/blob/8cd12e68d27e1c76b01abafccb0bcc795d0a8e04/hdfs-connector/pom.xml#L110) file in the <dependency> tag block that has the groupId attribute com.oracle.oci.sdk.

## Changes

See [CHANGELOG](/CHANGELOG.md).

## Known Issues

You can find information on any known issues with the connector [here](https://docs.cloud.oracle.com/Content/knownissues.htm) and under the “Issues” tab of this GitHub repository.
  You can find information on any known issues with the SDK [here](https://docs.cloud.oracle.com/iaas/Content/knownissues.htm) and under the [“Issues” tab of this GitHub repository](https://github.com/oracle/oci-hdfs-connector/issues).

### Potential data corruption issue for OCI HDFS Connector with `RefreshableOnNotAuthenticatedProvider`

**Details**: If you are using version 3.2.1.1 or earlier of the OCI HDFS Connector and you use a `RefreshableOnNotAuthenticatedProvider` (e.g. `InstancePrincipalsCustomAuthenticator`, or generally for Resource Principals or Instance Principals) you may be affected by **silent data corruption**.

**Workaround**: Update the OCI HDFS Connector to version 3.2.1.3 or later. For more information about this issue and workarounds, see [Potential data corruption issue for OCI HDFS Connector with `RefreshableOnNotAuthenticatedProvider`](https://github.com/oracle/oci-hdfs-connector/issues/35).

**Direct link to this issue**: [Potential data corruption issue with OCI HDFS Connector on binary data upload with `RefreshableOnNotAuthenticatedProvider`](https://docs.cloud.oracle.com/en-us/iaas/Content/knownissues.htm#knownissues_topic_Potential_data_corruption_with_OCI_Java_SDK_on_binary_data_upload_with_RefreshableOnNotAuthenticatedProvider_HDFS)

## Contributing

oci-hdfs-connector is an open source project. This project welcomes contributions from the community. Before submitting a pull request, please [review our contribution guide](./CONTRIBUTING.md)

## Security

Please consult the [security guide](./SECURITY.md) for our responsible security vulnerability disclosure process

## License

Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.

See [LICENSE](/LICENSE.txt) for more details.

package org.apache.flink.runtime.util;

import org.apache.hadoop.conf.Configuration;

/**
 * Stub required by iceberg-flink-runtime when Flink's own HadoopUtils is not
 * on the classpath (e.g. local Docker or AWS Managed Flink without hadoop-common).
 *
 * See: https://github.com/aws-samples/amazon-managed-service-for-apache-flink-examples
 *      /blob/main/python/IcebergSink/src/main/java/org/apache/flink/runtime/util/HadoopUtils.java
 */
public class HadoopUtils {

    public static Configuration getHadoopConfiguration(
            org.apache.flink.configuration.Configuration flinkConfiguration) {
        return new Configuration(false);
    }
}

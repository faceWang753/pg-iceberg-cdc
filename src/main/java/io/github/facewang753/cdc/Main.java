package io.github.facewang753.cdc;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;

/**
 * Runs the connector from a properties file.
 *
 * <pre>
 * source.url=jdbc:postgresql://localhost:5432/app
 * source.user=cdc
 * source.tables=public.orders,public.customers
 * catalog.type=rest
 * catalog.uri=http://localhost:8181
 * </pre>
 *
 * <p>The password is read from the PGPASSWORD environment variable. Every {@code catalog.*} entry
 * is passed to the Iceberg catalog with the prefix removed.
 */
public final class Main {
  private Main() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      System.err.println("usage: pg-iceberg-cdc <config.properties>");
      System.exit(2);
    }
    Properties p = new Properties();
    try (InputStream in = Files.newInputStream(Path.of(args[0]))) {
      p.load(in);
    }
    Config config =
        new Config(
            required(p, "source.url"),
            required(p, "source.user"),
            System.getenv().getOrDefault("PGPASSWORD", ""),
            p.getProperty("source.slot", "pg_iceberg_cdc"),
            p.getProperty("source.publication", "pg_iceberg_cdc"),
            List.of(required(p, "source.tables").split("\\s*,\\s*")),
            Integer.parseInt(p.getProperty("batch.max-rows", "50000")),
            Duration.ofMillis(Long.parseLong(p.getProperty("batch.flush-interval-ms", "5000"))));

    Map<String, String> catalogProperties = new HashMap<>();
    for (String name : p.stringPropertyNames()) {
      if (name.startsWith("catalog.")) {
        catalogProperties.put(name.substring("catalog.".length()), p.getProperty(name));
      }
    }
    Catalog catalog = CatalogUtil.buildIcebergCatalog("cdc", catalogProperties, new Configuration());

    Connector connector = new Connector(config, catalog);
    Thread main = Thread.currentThread();
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  connector.stop();
                  try {
                    main.join(30_000);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                }));
    System.out.println("replicating " + Arrays.toString(config.tables().toArray()));
    connector.run();
  }

  private static String required(Properties p, String name) {
    String value = p.getProperty(name);
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("missing required property " + name);
    }
    return value.trim();
  }
}

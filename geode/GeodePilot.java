import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.CacheFactory;
import org.apache.geode.cache.PartitionAttributesFactory;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.client.ClientCache;
import org.apache.geode.cache.client.ClientCacheFactory;
import org.apache.geode.cache.client.ClientRegionShortcut;
import org.apache.geode.cache.execute.Function;
import org.apache.geode.cache.execute.FunctionContext;
import org.apache.geode.cache.execute.FunctionService;
import org.apache.geode.cache.execute.RegionFunctionContext;
import org.apache.geode.cache.partition.PartitionRegionHelper;
import org.apache.geode.cache.server.CacheServer;
import org.apache.geode.distributed.Locator;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/** Local Geode data stores and the pilot's read-only recovery function. */
public final class GeodePilot {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String LOOPBACK = "127.0.0.1";
    private static final String ROWS = "PilotRows";
    private static final String PROOFS = "PilotProofs";
    private static final String ACTIVE = "active";
    private static final String FUNCTION = "evaluateWarmRecovery";
    private static final Set<String> MODES = Set.of("certify", "page-only", "raw", "rebuilt");

    private GeodePilot() {}

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "locator" -> runLocator();
            case "member" -> runMember(args[1], Integer.parseInt(args[2]));
            case "client" -> runClient(Integer.parseInt(args[1]), Integer.parseInt(args[2]));
            default -> throw new IllegalArgumentException("Unknown Geode process role " + args[0]);
        }
    }

    private static Properties peerProperties(String name) {
        Properties properties = new Properties();
        properties.setProperty("name", name);
        properties.setProperty("mcast-port", "0");
        properties.setProperty("bind-address", LOOPBACK);
        properties.setProperty("log-level", "warning");
        properties.setProperty("disable-auto-reconnect", "true");
        properties.setProperty("http-service-port", "0");
        properties.setProperty("jmx-manager", "false");
        properties.setProperty("enable-cluster-configuration", "false");
        return properties;
    }

    private static void runLocator() throws Exception {
        Locator locator = Locator.startLocatorAndDS(
            0, new File("locator.log"), InetAddress.getByName(LOOPBACK),
            peerProperties("pilot-locator"), true, true, LOOPBACK);
        Runtime.getRuntime().addShutdownHook(new Thread(locator::stop));
        ready(JSON.createObjectNode().put("port", locator.getPort()));
        new CountDownLatch(1).await();
    }

    private static void runMember(String name, int locatorPort) throws Exception {
        Properties properties = peerProperties(name);
        properties.setProperty("locators", LOOPBACK + "[" + locatorPort + "]");
        properties.setProperty("use-cluster-configuration", "false");
        Cache cache = new CacheFactory(properties).create();
        Runtime.getRuntime().addShutdownHook(new Thread(cache::close));
        cache.<String, String>createRegionFactory(RegionShortcut.PARTITION_REDUNDANT)
            .setPartitionAttributes(new PartitionAttributesFactory<String, String>()
                .setRedundantCopies(1)
                .create())
            .create(ROWS);
        cache.<String, String>createRegionFactory(RegionShortcut.REPLICATE).create(PROOFS);
        FunctionService.registerFunction(new Evaluate());
        CacheServer server = cache.addCacheServer();
        server.setBindAddress(LOOPBACK);
        server.setHostnameForClients(LOOPBACK);
        server.setPort(0);
        server.start();
        ready(JSON.createObjectNode().put("port", server.getPort()).put("member", name));
        new CountDownLatch(1).await();
    }

    private static void ready(ObjectNode status) throws Exception {
        Path temporary = Path.of("ready.tmp");
        Files.writeString(temporary, status.toString());
        Files.move(temporary, Path.of("ready.json"), StandardCopyOption.ATOMIC_MOVE);
    }

    private static void runClient(int first, int second) throws Exception {
        PrintStream wire = System.out;
        System.setOut(System.err);
        ClientCache cache = new ClientCacheFactory()
            .set("name", "pilot-client")
            .set("log-level", "warning")
            .addPoolServer(LOOPBACK, first)
            .addPoolServer(LOOPBACK, second)
            .setPoolReadTimeout(15_000)
            .setPoolRetryAttempts(3)
            .setPoolMaxConnections(12)
            .create();
        ExecutorService reads = Executors.newFixedThreadPool(4);
        try {
            Region<String, String> rows = cache
                .<String, String>createClientRegionFactory(ClientRegionShortcut.PROXY).create(ROWS);
            Region<String, String> proofs = cache
                .<String, String>createClientRegionFactory(ClientRegionShortcut.PROXY).create(PROOFS);
            AtomicLong gatewayEpoch = new AtomicLong(-1);
            ready(JSON.createObjectNode().put("client", true));
            try (BufferedReader input = new BufferedReader(
                    new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = input.readLine()) != null) {
                    JsonNode request = JSON.readTree(line);
                    if ("query".equals(request.path("op").asText())) {
                        reads.submit(() -> respond(wire, request,
                            () -> query(rows, gatewayEpoch, request)));
                    } else {
                        respond(wire, request, () -> apply(rows, proofs, gatewayEpoch, request));
                    }
                }
            }
        } finally {
            reads.shutdownNow();
            cache.close();
        }
    }

    @FunctionalInterface
    private interface Operation {
        JsonNode run() throws Exception;
    }

    private static void respond(PrintStream wire, JsonNode request, Operation operation) {
        ObjectNode response = JSON.createObjectNode().put("id", request.path("id").asLong(-1));
        try {
            response.set("result", operation.run());
        } catch (Exception e) {
            e.printStackTrace(System.err);
            response.put("error", e.toString());
        }
        wire.println(response);
    }

    private static JsonNode apply(
            Region<String, String> rows, Region<String, String> proofs, AtomicLong gatewayEpoch,
            JsonNode request) {
        switch (request.path("op").asText()) {
            case "put" -> {
                if (request.has("epoch") && integer(request, "epoch") != gatewayEpoch.get()) {
                    return JSON.createObjectNode().put("applied", false);
                }
                Map<String, String> entries = new LinkedHashMap<>();
                request.get("entries").fields().forEachRemaining(
                    entry -> entries.put(entry.getKey(), entry.getValue().toString()));
                rows.putAll(entries);
                return JSON.createObjectNode().put("applied", true);
            }
            case "install" -> {
                JsonNode proof = request.get("proof");
                long nextEpoch = integer(proof, "epoch");
                if (nextEpoch <= gatewayEpoch.get()) {
                    throw new IllegalArgumentException("The recovery epoch must advance");
                }
                proofs.put(ACTIVE, proof.toString());
                gatewayEpoch.set(nextEpoch);
                return JSON.createObjectNode().put("epoch", nextEpoch);
            }
            default -> throw new IllegalArgumentException("Unknown operation " + request.path("op"));
        }
    }

    private static JsonNode query(Region<String, String> rows, AtomicLong gatewayEpoch,
            JsonNode request) throws Exception {
        long requestedEpoch = integer(request, "epoch");
        String mode = request.path("mode").asText();
        if (!MODES.contains(mode)) {
            throw new IllegalArgumentException("Unknown query mode " + mode);
        }
        Set<String> keys = new HashSet<>();
        for (JsonNode key : request.get("keys")) {
            if (!key.isTextual()) {
                throw new IllegalArgumentException("The key is not a string");
            }
            keys.add(key.textValue());
        }
        if (keys.isEmpty()) {
            return JSON.createObjectNode();
        }
        if (gatewayEpoch.get() != requestedEpoch) {
            return rejected(keys, gatewayEpoch.get(), "stale-epoch");
        }
        ObjectNode arguments = JSON.createObjectNode().put("epoch", requestedEpoch).put("mode", mode);
        List<?> parts = (List<?>) FunctionService.onRegion(rows).withFilter(keys)
            .setArguments(arguments.toString())
            .execute(FUNCTION)
            .getResult();
        ObjectNode response = JSON.createObjectNode();
        for (Object payload : parts) {
            if (!(payload instanceof String memberResult)) {
                throw new IllegalStateException("Unexpected function result " + payload);
            }
            Iterator<Map.Entry<String, JsonNode>> entries = JSON.readTree(memberResult).fields();
            while (entries.hasNext()) {
                Map.Entry<String, JsonNode> result = entries.next();
                if (response.has(result.getKey())) {
                    throw new IllegalStateException("Duplicate owner response for " + result.getKey());
                }
                response.set(result.getKey(), result.getValue());
            }
        }
        if (gatewayEpoch.get() != requestedEpoch) {
            return rejected(keys, gatewayEpoch.get(), "stale-epoch");
        }
        for (String key : keys) {
            if (!response.has(key)) {
                response.set(key, result(requestedEpoch, null, "missing-owner-result"));
            }
        }
        return response;
    }

    private static ObjectNode rejected(Set<String> keys, long epoch, String reason) {
        ObjectNode response = JSON.createObjectNode();
        for (String key : keys) {
            response.set(key, result(epoch, null, reason));
        }
        return response;
    }

    private static ObjectNode result(long epoch, String member, String reason) {
        return JSON.createObjectNode().put("epoch", epoch).put("member", member)
            .put("reason", reason).put("certified", "served".equals(reason)).putNull("value");
    }

    private static long integer(JsonNode object, String field) {
        JsonNode value = object.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("Expected a signed 64-bit integer for " + field);
        }
        return value.longValue();
    }

    static final class Evaluate implements Function<String> {
        private static final long serialVersionUID = 1L;
        private transient volatile ParsedProof cachedProof;

        private record ParsedProof(String encoded, JsonNode evidence) {}

        @Override
        public String getId() {
            return FUNCTION;
        }

        @Override
        public boolean optimizeForWrite() {
            // Geode routes to each bucket's primary. The function does not mutate the row.
            return true;
        }

        @Override
        public void execute(FunctionContext<String> context) {
            try {
                RegionFunctionContext regionContext = (RegionFunctionContext) context;
                Region<String, String> rows = PartitionRegionHelper.getLocalDataForContext(regionContext);
                Region<String, String> proofs = regionContext.getCache().getRegion(PROOFS);
                JsonNode args = JSON.readTree(context.getArguments());
                String mode = args.path("mode").asText();
                long requestedEpoch = integer(args, "epoch");
                String member = regionContext.getCache().getDistributedSystem()
                    .getDistributedMember().getName();
                String storedProof = proofs.get(ACTIVE);
                JsonNode proof = readProof(storedProof);
                long observedEpoch = proof == null ? -1 : integer(proof, "epoch");

                ObjectNode response = JSON.createObjectNode();
                for (Object keyObject : regionContext.getFilter()) {
                    String key = (String) keyObject;
                    ObjectNode decision;
                    if (proof == null) {
                        decision = result(observedEpoch, member, "missing-proof");
                    } else if (requestedEpoch != observedEpoch) {
                        decision = result(observedEpoch, member, "stale-epoch");
                    } else {
                        String storedReceipt = rows.get(key);
                        decision = storedReceipt == null
                            ? result(observedEpoch, member, "missing-entry")
                            : evaluate(JSON.readTree(storedReceipt), proof, observedEpoch, member, mode);
                    }
                    response.set(key, decision);
                }
                regionContext.getResultSender().lastResult(response.toString());
            } catch (Exception e) {
                throw new IllegalStateException("Owner could not evaluate recovery proof", e);
            }
        }

        private JsonNode readProof(String encoded) throws Exception {
            if (encoded == null) {
                return null;
            }
            ParsedProof found = cachedProof;
            if (found == null || !encoded.equals(found.encoded())) {
                found = new ParsedProof(encoded, JSON.readTree(encoded));
                cachedProof = found;
            }
            return found.evidence();
        }

        private ObjectNode evaluate(JsonNode receipt, JsonNode proof, long epoch, String member,
                String mode) {
            if ("retired".equals(proof.path("kind").asText())) {
                return result(epoch, member, "retired");
            }
            boolean rebuildBinding = "sql-rebuild".equals(proof.path("kind").asText());
            boolean rebuildEntry = "sql-rebuild".equals(receipt.path("kind").asText());
            if ("rebuilt".equals(mode)) {
                if (!rebuildBinding || !rebuildEntry || !proof.path("complete").asBoolean(false)
                        || !sameText(receipt, proof, "origin")
                        || !sameText(receipt, proof, "relation")
                        || integer(receipt, "epoch") != epoch
                        || integer(receipt, "replay_end") != integer(proof, "replay_end")) {
                    return result(epoch, member, "rebuild-mismatch");
                }
                JsonNode value = receipt.path("value");
                if (!value.isNull() && !value.isTextual()) {
                    return result(epoch, member, "invalid-rebuilt-value");
                }
                return result(epoch, member, "served").set("value", value);
            }
            if (rebuildBinding || rebuildEntry) {
                return result(epoch, member, "rebuild-mismatch");
            }
            if ("raw".equals(mode)) {
                return result(epoch, member, "raw").set("receipt", receipt);
            }
            if (!proof.path("complete").isBoolean() || !proof.path("complete").booleanValue()) {
                return result(epoch, member, "incomplete-proof");
            }
            if (!sameText(receipt, proof, "origin")) {
                return result(epoch, member, "origin-mismatch");
            }
            if (!sameText(receipt, proof, "relation")) {
                return result(epoch, member, "relation-mismatch");
            }
            long lo = integer(receipt, "lo");
            long hi = integer(receipt, "hi");
            long floor = integer(proof, "floor");
            if (floor < 0 || lo < floor || lo > hi || hi > integer(proof, "replay_end")) {
                return result(epoch, member, "wal-range");
            }
            if (!"page-only".equals(mode) && integer(receipt, "xmax") != 0) {
                return result(epoch, member, "pending-visibility");
            }
            long block = integer(receipt, "block");
            JsonNode changed = proof.path("changed");
            if (block < 0 || !changed.isObject() || !receipt.path("value").isTextual()) {
                return result(epoch, member, "invalid-evidence");
            }
            String blockKey = Long.toString(block);
            if (changed.has(blockKey)) {
                long changeEnd = integer(changed, blockKey);
                if (changeEnd < 0) {
                    return result(epoch, member, "invalid-evidence");
                }
                if (changeEnd > lo) {
                    return result(epoch, member, "changed-page");
                }
            }
            return result(epoch, member, "served").put("value", receipt.get("value").textValue());
        }

        private boolean sameText(JsonNode left, JsonNode right, String field) {
            return left.path(field).isTextual() && left.path(field).equals(right.path(field));
        }
    }
}

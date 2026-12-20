// Source-file launch on spt-base's runtime classpath. No driver or node startup.
import com.dell.spt.base.config.*;
import com.dell.spt.base.config.el.CompositeExpressionInputBuilder;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.*;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.io.yaml.YamlSchemaProviderBase;
import java.io.*;
import java.nio.file.*;
import java.util.*;

class Compare {
    static final ObjectMapper JSON = new ObjectMapper();

    static Config load(Path engine) throws Exception {
        List<Config> configs = new ArrayList<>();
        try (var paths = Files.walk(engine)) {
            for (var path : paths.filter(p -> p.toString().matches(".*/src/main/resources/config-schema.*[.]yaml"))
                    .sorted(Comparator.comparing(Path::toString)).toList()) {
                var schema = new YamlSchemaProviderBase() {
                    public String id() { return "fixture"; }
                    protected InputStream schemaInputStream() throws IOException { return Files.newInputStream(path); }
                }.schema();
                var defaults = path.resolveSibling("config/" + path.getFileName().toString().replace("config-schema","defaults"));
                configs.add(ConfigUtil.loadConfig(defaults.toFile(), schema));
            }
        }
        if (configs.size() != 12) throw new AssertionError("expected twelve YAML pairs");
        configs.add(configs.removeFirst()); // base last as in Main.collectDefaults
        return ConfigUtil.merge("-", configs);
    }

    static void set(Config config, Map<String,String> args, Map<String,List<String>> lists) {
        List<Map<String,Object>> aliases = config.listVal("aliasing");
        ConfigUtil.validateListValues(config, lists, aliases);
        var values = AliasingUtil.apply(args, aliases);
        ConfigUtil.validateBooleanValues(config, values);
        ConfigUtil.setValues(config, values);
    }

    static JsonNode masked(Config config) {
        var tree = ConfigUtil.configTree(config);
        ConfigUtil.maskCredentials(tree);
        return JSON.valueToTree(tree);
    }

    static Object names(Object schema) {
        if (schema instanceof Map<?,?> branch) {
            Map<String,Object> result = new TreeMap<>();
            branch.forEach((name, child) -> result.put(name.toString(), names(child)));
            return result;
        }
        return switch (ConfigUtil.schemaTypeName((Class<?>) schema)) {
            case "value" -> "any";
            case "number" -> "double";
            default -> ConfigUtil.schemaTypeName((Class<?>) schema);
        };
    }

    // Exercise the actual Entry Node methods without starting RMI or a driver.
    // These methods have package visibility in the engine.
    static void checkSlices(Path here, Config defaults) throws Exception {
        var type = com.dell.spt.base.load.step.client.LoadStepClientBase.class;
        var configured = type.getDeclaredMethod("remoteNodeAddrs", Config.class);
        var participants = type.getDeclaredMethod("participatingRemoteNodeAddrs", Config.class, List.class);
        var slice = type.getDeclaredMethod("sliceConfig", Config.class, int.class, List.class, boolean.class, boolean.class);
        for (var method : List.of(configured, participants, slice)) method.setAccessible(true);
        var cases = JSON.readTree(here.resolve("slices.json").toFile());
        try (var metrics = new com.dell.spt.base.metrics.MetricsManagerImpl(
                com.dell.spt.base.concurrent.ServiceTaskExecutor.VT_EXECUTOR);
             var client = new com.dell.spt.base.load.step.linear.LinearLoadStepClient(defaults, List.of(), null, metrics)) {
            for (var test : cases) {
                var name = test.get("name").asText();
                var step = ConfigUtil.copyOf(defaults);
                set(step, CliArgUtil.parseArgs(JSON.treeToValue(test.get("args"), String[].class)), Map.of());
                var nodes = (List<?>) participants.invoke(null, step, configured.invoke(client, step));
                var exact = step.boolVal("storage-integrity-output-requireExactCount");
                List<?> slices;
                try {
                    slices = (List<?>) slice.invoke(client, step, nodes.size() + 1, nodes, exact, true);
                } catch (java.lang.reflect.InvocationTargetException e) {
                    if (test.path("error").asBoolean() && e.getCause() instanceof com.dell.spt.base.control.run.RunTerminalException) continue;
                    throw e;
                }
                if (test.path("error").asBoolean()) throw new AssertionError("accepted " + name);
                for (var entry : test.get("expect").properties()) {
                    if (entry.getValue().size() != slices.size()) throw new AssertionError(name + " participation");
                    for (int i = 0; i < slices.size(); i++) {
                        var config = (Config) slices.get(i);
                        if (!config.listVal("load-step-node-addrs").isEmpty()
                                || !config.mapVal("storage-net-nodeInterfaces").isEmpty())
                            throw new AssertionError(name + " recursive distribution");
                        var actual = masked(config).at(entry.getKey());
                        if (!entry.getValue().get(i).toString().equals(actual.toString()))
                            throw new AssertionError(name + " mismatch at " + entry.getKey() + " slice " + i + " got " + actual);
                    }
                }
            }
        }
        System.out.println("Java slice cases passed: " + cases.size());
    }

    public static void main(String[] args) throws Exception {
        var here = Path.of(args[0]);
        var defaults = load(here.resolve("../../engine").normalize());
        var snapshot = JSON.readTree(here.resolve("../../rust/crates/spt-config/config.json").toFile());
        if (!snapshot.get(0).equals(JSON.valueToTree(names(defaults.schema()))))
            throw new AssertionError("Java and embedded schemas differ");
        // The source YAML uses integral literals for some double settings. Compare
        // numeric values across the source and the typed Java configuration.
        if (!snapshot.get(1).equals((a,b) -> a.isNumber() && b.isNumber()
                ? a.decimalValue().compareTo(b.decimalValue()) : (a.equals(b) ? 0 : 1), masked(defaults)))
            throw new AssertionError("Java and embedded defaults differ");
        var scenarios = JSON.readTree(here.resolve("scenarios.json").toFile());
        var cases = JSON.readTree(here.resolve("cases.json").toFile());
        for (var test : cases) {
            var name = test.get("name").asText();
            var flags = ConfigUtil.copyOf(defaults);
            try {
                set(flags, CliArgUtil.parseArgs(JSON.treeToValue(test.get("args"), String[].class)), Map.of());
            } catch (RuntimeException e) {
                if (test.path("error").asBoolean()) continue;
                throw new AssertionError(name + " failed with " + e.getClass().getName());
            }
            if (test.path("error").asBoolean()) throw new AssertionError("accepted " + name);
            var actual = masked(flags);
            test.get("expect").properties().forEach(entry -> {
                if (!entry.getValue().toString().equals(actual.at(entry.getKey()).toString()))
                    throw new AssertionError(name + " mismatch at " + entry.getKey());
            });
            for (var scenario : scenarios) {
                if (!scenario.get("name").asText().equals(name)) continue;
                var step = ConfigUtil.copyOf(defaults);
                for (var overlay : scenario.get("overlays")) {
                    Map<String,String> flat = new HashMap<>();
                    Map<String,List<String>> lists = new HashMap<>();
                    ConfigUtil.flatten(JSON.convertValue(overlay, new TypeReference<Map<String,Object>>(){}), flat, lists, "-", null);
                    set(step, flat, lists);
                }
                if (!ConfigUtil.configTree(step).equals(ConfigUtil.configTree(flags))
                        || step.intVal("storage-driver-limit-concurrency") != 4
                        || step.boolVal("load-op-recycle-mode") != name.startsWith("read")
                        || step.longVal("load-op-limit-count") != (name.equals("read-duration") ? 0 : 12)) {
                    throw new AssertionError(name + " scenario and flags differ");
                }
            }
        }
        for (var test : JSON.readTree(here.resolve("expressions.json").toFile())) {
            try (var input = CompositeExpressionInputBuilder.newInstance().expression(test.get(0).asText()).build()) {
                if (!test.get(1).asText().equals(input.get())) throw new AssertionError("EL result mismatch for " + test.get(0));
            }
        }
        checkSlices(here, defaults);
        System.out.println("Java configuration cases passed: " + cases.size());
    }
}

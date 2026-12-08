package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsValue;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.json.JsonData;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.apmosys.kubernetes.util.EsQueryService.*;

/**
 * Cluster list page (features/Infrastructure/kubernetes/kubernetes.component).
 *
 * How a "cluster" is identified:
 *   Metricbeat data has no cluster name today, so the cluster key is configurable via
 *   k8s.cluster.field. Default is host.name (works for single-node CRC). For multi-node
 *   clusters switch it to orchestrator.cluster.name once the agent sends it.
 *
 * Two phases:
 *   1. Discover clusters seen in [st, et] and each one's last-seen timestamp.
 *   2. For every cluster, take a snapshot of the last k8s.snapshot.window before its
 *      last-seen time. A cluster that stopped reporting still shows its last known
 *      numbers, marked "Stale".
 */
@Service
@RequiredArgsConstructor
public class ClusterInventoryService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    @Value("${k8s.cluster.field:host.name}")
    private String clusterField;

    @Value("${k8s.inventory.lookback-minutes:1440}")
    private long lookbackMinutes;

    @Value("${k8s.snapshot.window-minutes:5}")
    private long snapshotWindowMinutes;

    @Value("${k8s.telemetry.stale-after-minutes:5}")
    private long staleAfterMinutes;

    @Value("${k8s.pressure.threshold-pct:80}")
    private double pressureThresholdPct;

    private static final String DS_STATE_NODE = "kubernetes.state_node";
    private static final String DS_NODE = "kubernetes.node";
    private static final String DS_STATE_POD = "kubernetes.state_pod";
    private static final String DS_STATE_NAMESPACE = "kubernetes.state_namespace";
    private static final String DS_STATE_SERVICE = "kubernetes.state_service";
    private static final List<String> NAMESPACE_DATASETS = List.of(DS_STATE_NAMESPACE, DS_STATE_POD,
            DS_STATE_SERVICE, "kubernetes.state_deployment", "kubernetes.state_persistentvolumeclaim");

    /** Workload kinds the frontend shows, and the dataset + name field for each. */
    private static final Map<String, String[]> WORKLOAD_SOURCES = new LinkedHashMap<>();
    static {
        WORKLOAD_SOURCES.put("deployment", new String[]{"kubernetes.state_deployment", "kubernetes.deployment.name"});
        WORKLOAD_SOURCES.put("daemonset", new String[]{"kubernetes.state_daemonset", "kubernetes.daemonset.name"});
        WORKLOAD_SOURCES.put("statefulset", new String[]{"kubernetes.state_statefulset", "kubernetes.statefulset.name"});
        WORKLOAD_SOURCES.put("cronjob", new String[]{"kubernetes.state_cronjob", "kubernetes.cronjob.name"});
        WORKLOAD_SOURCES.put("job", new String[]{"kubernetes.state_job", "kubernetes.job.name"});
    }

    // ------------------------------------------------------------------ public API

    public ServiceResponse getClusters(String st, String et) throws IOException {
        Instant end = (et == null || et.isBlank()) ? Instant.now() : CommonUtils.parseInstant(et);
        Instant start = (st == null || st.isBlank()) ? end.minus(Duration.ofMinutes(lookbackMinutes)) : CommonUtils.parseInstant(st);

        Map<String, Instant> lastSeenByCluster = discoverClusters(start, end);

        List<Map<String, Object>> clusters = new ArrayList<>();
        for (Map.Entry<String, Instant> e : lastSeenByCluster.entrySet()) {
            clusters.add(buildClusterRow(e.getKey(), e.getValue()));
        }
        clusters.sort(Comparator.comparing(c -> String.valueOf(c.get("name"))));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("summary", buildSummary(clusters));
        result.put("clusters", clusters);
        result.put("window", Map.of("st", start.toString(), "et", end.toString()));

        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(result);
        return response;
    }

    // ------------------------------------------------------------------ phase 1: discover

    private Map<String, Instant> discoverClusters(Instant start, Instant end) throws IOException {
        SearchRequest req = SearchRequest.of(s -> s.index(index)
                .size(0)
                .query(q -> q.bool(b -> b
                        .filter(timerangeFilter(start, end))
                        .filter(f -> f.term(t -> t.field("event.module").value("kubernetes")))))
                .aggregations("clusters", a -> a
                        .terms(t -> t.field(clusterField).size(500))
                        .aggregations("lastSeen", max("@timestamp"))));

        SearchResponse<Void> resp = client.search(req, Void.class);

        Map<String, Instant> out = new LinkedHashMap<>();
        for (StringTermsBucket b : resp.aggregations().get("clusters").sterms().buckets().array()) {
            Double ts = b.aggregations().get("lastSeen").max().value();
            if (ts == null || ts.isNaN()) continue;
            out.put(b.key().stringValue(), Instant.ofEpochMilli(ts.longValue()));
        }
        return out;
    }

    // ------------------------------------------------------------------ phase 2: snapshot

    private Map<String, Object> buildClusterRow(String cluster, Instant lastSeen) throws IOException {
        Instant snapEnd = lastSeen.plusSeconds(1);
        Instant snapStart = lastSeen.minus(Duration.ofMinutes(snapshotWindowMinutes));

        Map<String, Aggregation> aggs = new LinkedHashMap<>();

        // state_namespace only reports some namespaces, so count every namespace seen in these datasets
        // (the same sources as NamespaceTableService)
        aggs.put("namespaces", Aggregation.of(a -> a
                .filter(f -> f.terms(t -> t.field("data_stream.dataset")
                        .terms(v -> v.value(NAMESPACE_DATASETS.stream().map(FieldValue::of).toList()))))
                .aggregations("count", cardinality("kubernetes.namespace"))));
        aggs.put("pods", inDataset(DS_STATE_POD, Map.of("count", cardinality("kubernetes.pod.uid"))));
        aggs.put("services", inDataset(DS_STATE_SERVICE, namespacedCount("kubernetes.service.name")));
        WORKLOAD_SOURCES.forEach((kind, src) -> aggs.put("wl_" + kind, inDataset(src[0], namespacedCount(src[1]))));

        // Per-node desired state from kube-state-metrics.
        aggs.put("stateNodes", inDataset(DS_STATE_NODE, Map.of(
                "byNode", Aggregation.of(a -> a
                        .terms(t -> t.field("kubernetes.node.name").size(1000))
                        .aggregations("latest", latestOf(
                                "kubernetes.node.status.ready",
                                "kubernetes.node.status.memory_pressure",
                                "kubernetes.node.status.disk_pressure",
                                "kubernetes.node.status.pid_pressure",
                                "kubernetes.node.cpu.capacity.cores",
                                "kubernetes.node.cpu.allocatable.cores",
                                "kubernetes.node.memory.allocatable.bytes",
                                "kubernetes.node.kubelet.version"))),
                "labels", Aggregation.of(a -> a.topHits(th -> th
                        .size(1)
                        .sort(so -> so.field(f -> f.field("@timestamp").order(SortOrder.Desc)))
                        .source(src -> src.filter(sf -> sf.includes("kubernetes.labels", "kubernetes.node.labels")))))
        )));

        // Per-node actual usage from kubelet /stats/summary.
        aggs.put("usageNodes", inDataset(DS_NODE, Map.of(
                "byNode", Aggregation.of(a -> a
                        .terms(t -> t.field("kubernetes.node.name").size(1000))
                        .aggregations("latest", latestOf(
                                "kubernetes.node.cpu.usage.nanocores",
                                "kubernetes.node.memory.workingset.bytes",
                                "kubernetes.node.fs.used.bytes",
                                "kubernetes.node.fs.capacity.bytes")))
        )));

        SearchRequest req = SearchRequest.of(s -> s.index(index)
                .size(0)
                .query(q -> q.bool(b -> b
                        .filter(f -> f.term(t -> t.field(clusterField).value(cluster)))
                        .filter(timerangeFilter(snapStart, snapEnd))))
                .aggregations(aggs));

        SearchResponse<Void> resp = client.search(req, Void.class);
        Map<String, Aggregate> r = resp.aggregations();

        // ---- counts
        long namespaces = (long) r.get("namespaces").filter().aggregations().get("count").cardinality().value();
        long pods = (long) r.get("pods").filter().aggregations().get("count").cardinality().value();
        long services = sumBucketValue(r.get("services"));

        Map<String, Long> workloadBreakdown = new LinkedHashMap<>();
        long workloads = 0;
        for (String kind : WORKLOAD_SOURCES.keySet()) {
            long n = sumBucketValue(r.get("wl_" + kind));
            workloadBreakdown.put(kind, n);
            workloads += n;
        }

        // ---- nodes: desired state
        List<StringTermsBucket> stateNodeBuckets = r.get("stateNodes").filter().aggregations()
                .get("byNode").sterms().buckets().array();
        int nodeCount = stateNodeBuckets.size();
        int notReady = 0, memPressureNodes = 0, diskPressureNodes = 0, pidPressureNodes = 0;
        double cpuCapacity = 0, cpuAllocatable = 0, memAllocatable = 0;
        String version = null;
        for (StringTermsBucket nb : stateNodeBuckets) {
            Map<String, FieldValue> m = latestValues(nb);
            if (!"true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.ready")))) notReady++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.memory_pressure")))) memPressureNodes++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.disk_pressure")))) diskPressureNodes++;
            if ("true".equalsIgnoreCase(asString(m.get("kubernetes.node.status.pid_pressure")))) pidPressureNodes++;
            cpuCapacity += asDouble(m.get("kubernetes.node.cpu.capacity.cores"));
            cpuAllocatable += asDouble(m.get("kubernetes.node.cpu.allocatable.cores"));
            memAllocatable += asDouble(m.get("kubernetes.node.memory.allocatable.bytes"));
            if (version == null) version = asString(m.get("kubernetes.node.kubelet.version"));
        }

        // ---- nodes: actual usage
        double cpuUsedCores = 0, memUsed = 0, fsUsed = 0, fsCapacity = 0;
        for (StringTermsBucket nb : r.get("usageNodes").filter().aggregations()
                .get("byNode").sterms().buckets().array()) {
            Map<String, FieldValue> m = latestValues(nb);
            cpuUsedCores += asDouble(m.get("kubernetes.node.cpu.usage.nanocores")) / 1e9;
            memUsed += asDouble(m.get("kubernetes.node.memory.workingset.bytes"));
            fsUsed += asDouble(m.get("kubernetes.node.fs.used.bytes"));
            fsCapacity += asDouble(m.get("kubernetes.node.fs.capacity.bytes"));
        }

        Double cpuPct = pct(cpuUsedCores, cpuAllocatable > 0 ? cpuAllocatable : cpuCapacity);
        Double memPct = pct(memUsed, memAllocatable);
        Double diskPct = pct(fsUsed, fsCapacity);

        boolean cpuPressure = cpuPct != null && cpuPct >= pressureThresholdPct;
        boolean memPressure = memPressureNodes > 0 || (memPct != null && memPct >= pressureThresholdPct);
        boolean diskPressure = diskPressureNodes > 0 || (diskPct != null && diskPct >= pressureThresholdPct);

        // ---- provider guessed from node labels
        Map<String, Object> labels = extractLabels(r.get("stateNodes"));
        String[] provider = inferProvider(labels);

        // ---- telemetry + health
        boolean stale = Duration.between(lastSeen, Instant.now()).toMinutes() > staleAfterMinutes;
        boolean issues = stale || notReady > 0 || memPressureNodes > 0 || diskPressureNodes > 0 || pidPressureNodes > 0;

        List<String> issueReasons = new ArrayList<>();
        if (stale) issueReasons.add("Telemetry stale");
        if (notReady > 0) issueReasons.add(notReady + " node(s) not ready");
        if (memPressureNodes > 0) issueReasons.add("Memory pressure on " + memPressureNodes + " node(s)");
        if (diskPressureNodes > 0) issueReasons.add("Disk pressure on " + diskPressureNodes + " node(s)");
        if (pidPressureNodes > 0) issueReasons.add("PID pressure on " + pidPressureNodes + " node(s)");

        // ---- row, shaped like the frontend's Cluster interface
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", cluster);
        row.put("meta", provider[3]);                // no environment field in data yet
        row.put("environment", null);                // skipped: not in data
        row.put("status", issues ? "Issues" : "Healthy");
        row.put("statusReasons", issueReasons);
        row.put("provider", provider[0]);
        row.put("providerIcon", provider[1]);
        row.put("clusterIcon", provider[2]);
        row.put("distribution", provider[3]);
        row.put("version", version);
        row.put("namespaces", namespaces);
        row.put("workloads", workloads);
        row.put("workloadBreakdown", workloadBreakdown);
        row.put("services", services);
        row.put("nodes", nodeCount);
        row.put("pods", pods);
        row.put("alertsCount", null);                // skipped: no alert source yet
        row.put("alertsDetail", "-");
        row.put("resourcePressure", pressure(cpuPressure, memPressure, diskPressure, cpuPct, memPct, diskPct));
        row.put("usage", mapOf(
                "cpuPct", cpuPct, "memoryPct", memPct, "diskPct", diskPct,
                "cpuUsedCores", round2(cpuUsedCores), "cpuAllocatableCores", round2(cpuAllocatable),
                "memoryUsedBytes", (long) memUsed, "memoryAllocatableBytes", (long) memAllocatable));
        row.put("pressureFlags", Map.of("cpu", cpuPressure, "memory", memPressure, "disk", diskPressure));
        row.put("telemetry", stale ? "Stale" : "Reporting");
        row.put("lastSeen", lastSeen.toString());
        return row;
    }

    private Map<String, Object> buildSummary(List<Map<String, Object>> clusters) {
        long healthy = clusters.stream().filter(c -> "Healthy".equals(c.get("status"))).count();
        long nodes = clusters.stream().mapToLong(c -> ((Number) c.get("nodes")).longValue()).sum();
        long pods = clusters.stream().mapToLong(c -> ((Number) c.get("pods")).longValue()).sum();
        long cpu = 0, mem = 0, disk = 0, anyPressure = 0, stale = 0;
        for (Map<String, Object> c : clusters) {
            @SuppressWarnings("unchecked")
            Map<String, Boolean> f = (Map<String, Boolean>) c.get("pressureFlags");
            if (f.get("cpu")) cpu++;
            if (f.get("memory")) mem++;
            if (f.get("disk")) disk++;
            if (f.get("cpu") || f.get("memory") || f.get("disk")) anyPressure++;
            if ("Stale".equals(c.get("telemetry"))) stale++;
        }
        return mapOf(
                "totalClusters", clusters.size(),
                "healthyClusters", healthy,
                "issueClusters", clusters.size() - healthy,
                "totalNodes", nodes,
                "totalPods", pods,
                "resourcePressureClusters", anyPressure,
                "cpuPressureCount", cpu,
                "memoryPressureCount", mem,
                "diskPressureCount", disk,
                "staleTelemetryClusters", stale,
                "alertingClusters", null,       // skipped: no alert source yet
                "criticalAlerts", null,
                "warningAlerts", null);
    }

    // ------------------------------------------------------------------ agg builders

    private static Aggregation inDataset(String dataset, Map<String, Aggregation> sub) {
        return Aggregation.of(a -> a
                .filter(f -> f.term(t -> t.field("data_stream.dataset").value(dataset)))
                .aggregations(sub));
    }

    /** Count unique namespace/name pairs, so two objects with the same name in different namespaces both count. */
    private static Map<String, Aggregation> namespacedCount(String nameField) {
        Map<String, Aggregation> m = new LinkedHashMap<>();
        m.put("byNs", Aggregation.of(a -> a
                .terms(t -> t.field("kubernetes.namespace").size(10000))
                .aggregations("names", cardinality(nameField))));
        m.put("total", Aggregation.of(a -> a.sumBucket(sb -> sb.bucketsPath(bp -> bp.single("byNs>names")))));
        return m;
    }

    private static Aggregation latestOf(String... fields) {
        List<TopMetricsValue> metrics = Arrays.stream(fields)
                .map(f -> TopMetricsValue.of(v -> v.field(f)))
                .toList();
        return Aggregation.of(a -> a.topMetrics(tm -> tm
                .metrics(metrics)
                .size(1)
                .sort(s -> s.field(sf -> sf.field("@timestamp").order(SortOrder.Desc)))));
    }

    // ------------------------------------------------------------------ result helpers

    private static long sumBucketValue(Aggregate datasetFilter) {
        Aggregate total = datasetFilter.filter().aggregations().get("total");
        if (total == null) return 0;
        Double v = total.simpleValue().value();
        return (v == null || v.isNaN()) ? 0 : v.longValue();
    }

    private static Map<String, FieldValue> latestValues(StringTermsBucket bucket) {
        var top = bucket.aggregations().get("latest").topMetrics().top();
        return top.isEmpty() ? Map.of() : top.get(0).metrics();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> extractLabels(Aggregate stateNodes) {
        List<Hit<JsonData>> hits = stateNodes.filter().aggregations().get("labels").topHits().hits().hits();
        if (hits.isEmpty() || hits.get(0).source() == null) return Map.of();
        Map<String, Object> src = hits.get(0).source().to(Map.class);
        Map<String, Object> k8s = (Map<String, Object>) src.getOrDefault("kubernetes", Map.of());
        Object labels = k8s.get("labels");
        if (labels == null && k8s.get("node") instanceof Map<?, ?> node) labels = node.get("labels");
        return labels instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    /**
     * Guess the provider from well-known node labels.
     * Metricbeat replaces dots in label keys with underscores, e.g. kubernetes.azure.com -> kubernetes_azure_com.
     * Returns [provider, providerIcon, clusterIcon, distribution] using the frontend's values.
     */
    private static String[] inferProvider(Map<String, Object> labels) {
        Set<String> keys = labels.keySet();
        if (keys.stream().anyMatch(k -> k.startsWith("kubernetes_azure_com"))) return new String[]{"Azure", "azure", "aks", "Azure AKS"};
        if (keys.stream().anyMatch(k -> k.startsWith("eks_amazonaws_com"))) return new String[]{"AWS", "aws", "eks", "EKS"};
        if (keys.stream().anyMatch(k -> k.startsWith("cloud_google_com/gke"))) return new String[]{"GCP", "gcp", "gke", "GKE"};
        if (keys.stream().anyMatch(k -> k.startsWith("node_openshift_io"))) return new String[]{"Self-managed", "generic", "cube", "OpenShift"};
        return new String[]{"Self-managed", "generic", "cube", "Generic"};
    }

    private static Map<String, Object> pressure(boolean cpu, boolean mem, boolean disk, Double cpuPct, Double memPct, Double diskPct) {
        List<String> parts = new ArrayList<>();
        if (cpu) parts.add("CPU " + Math.round(cpuPct) + "%");
        if (mem) parts.add(memPct != null ? "Memory " + Math.round(memPct) + "%" : "Memory");
        if (disk) parts.add(diskPct != null ? "Disk " + Math.round(diskPct) + "%" : "Disk");
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", parts.isEmpty() ? "normal" : "pressure");
        m.put("text", parts.isEmpty() ? "Normal" : String.join(", ", parts));
        return m;
    }

    private static String asString(FieldValue v) {
        if (v == null || v.isNull()) return null;
        if (v.isString()) return v.stringValue();
        if (v.isBoolean()) return String.valueOf(v.booleanValue());
        if (v.isLong()) return String.valueOf(v.longValue());
        if (v.isDouble()) return String.valueOf(v.doubleValue());
        return null;
    }

    private static double asDouble(FieldValue v) {
        if (v == null || v.isNull()) return 0;
        if (v.isDouble()) return v.doubleValue();
        if (v.isLong()) return v.longValue();
        if (v.isString()) {
            try { return Double.parseDouble(v.stringValue()); } catch (NumberFormatException e) { return 0; }
        }
        return 0;
    }

    private static Double pct(double used, double total) {
        return total > 0 ? round2(used * 100.0 / total) : null;
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    /** Map.of() rejects nulls; this keeps insertion order and allows null for skipped fields. */
    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }
}
package com.apmosys.kubernetes.service;

import static com.apmosys.kubernetes.util.EsLatest.asDouble;
import static com.apmosys.kubernetes.util.EsLatest.asString;
import static com.apmosys.kubernetes.util.EsLatest.finite;
import static com.apmosys.kubernetes.util.EsLatest.intervalSeconds;
import static com.apmosys.kubernetes.util.EsLatest.latestAny;
import static com.apmosys.kubernetes.util.EsLatest.latestOf;
import static com.apmosys.kubernetes.util.EsLatest.num;
import static com.apmosys.kubernetes.util.EsLatest.path;
import static com.apmosys.kubernetes.util.EsLatest.str;
import static com.apmosys.kubernetes.util.EsQueryService.cardinality;
import static com.apmosys.kubernetes.util.EsQueryService.datasetFilter;
import static com.apmosys.kubernetes.util.EsQueryService.dateHistrogram;
import static com.apmosys.kubernetes.util.EsQueryService.hostFilter;
import static com.apmosys.kubernetes.util.EsQueryService.max;
import static com.apmosys.kubernetes.util.EsQueryService.min;
import static com.apmosys.kubernetes.util.EsQueryService.terms;
import static com.apmosys.kubernetes.util.EsQueryService.termsFilter;
import static com.apmosys.kubernetes.util.EsQueryService.timerangeFilter;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import com.apmosys.kubernetes.util.ServiceResponse;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

/**
 * Namespace pages: list (one row per namespace), details overview and usage time series.
 * Fields that are not in the database (quotas, events, throttling, OOM kills, alerts ...) are returned as null.
 */
@Service
@RequiredArgsConstructor
public class NamespaceMetricsService {

    private static final int MAX_ITEMS = 10000;
    private static final Duration STATUS_WINDOW = Duration.ofMinutes(5);

    private static final String DS_POD = "kubernetes.pod";
    private static final String DS_CONTAINER = "kubernetes.container";
    private static final String DS_VOLUME = "kubernetes.volume";
    private static final String DS_STATE_POD = "kubernetes.state_pod";
    private static final String DS_STATE_NODE = "kubernetes.state_node";
    private static final String DS_STATE_NAMESPACE = "kubernetes.state_namespace";
    private static final String DS_STATE_CONTAINER = "kubernetes.state_container";
    private static final String DS_STATE_DEPLOYMENT = "kubernetes.state_deployment";
    private static final String DS_STATE_DAEMONSET = "kubernetes.state_daemonset";
    private static final String DS_STATE_REPLICASET = "kubernetes.state_replicaset";
    private static final String DS_STATE_SERVICE = "kubernetes.state_service";
    private static final String DS_STATE_PVC = "kubernetes.state_persistentvolumeclaim";

    private static final String NAMESPACE = "kubernetes.namespace";
    private static final String POD_NAME = "kubernetes.pod.name";
    private static final String POD_PHASE = "kubernetes.pod.status.phase";
    private static final String POD_CPU = "kubernetes.pod.cpu.usage.nanocores";
    private static final String POD_MEM_WS = "kubernetes.pod.memory.working_set.bytes";
    private static final String POD_MEM_USAGE = "kubernetes.pod.memory.usage.bytes";
    private static final String POD_RX = "kubernetes.pod.network.rx.bytes";
    private static final String POD_TX = "kubernetes.pod.network.tx.bytes";
    private static final String RESTARTS = "kubernetes.container.status.restarts";
    private static final String ROOTFS_USED = "kubernetes.container.rootfs.used.bytes";
    private static final String NODE_NAME = "kubernetes.node.name";
    private static final String NODE_CPU_ALLOC = "kubernetes.node.cpu.allocatable.cores";
    private static final String NODE_MEM_ALLOC = "kubernetes.node.memory.allocatable.bytes";
    private static final String NS_TERMINATING = "kubernetes.state_namespace.status.terminating";
    private static final String NS_CREATED = "kubernetes.state_namespace.created.sec";
    private static final String DEP_NAME = "kubernetes.deployment.name";
    private static final String DEP_DESIRED = "kubernetes.deployment.replicas.desired";
    private static final String DEP_AVAILABLE = "kubernetes.deployment.replicas.available";
    private static final String DS_NAME = "kubernetes.daemonset.name";
    private static final String DS_DESIRED = "kubernetes.daemonset.replicas.desired";
    private static final String DS_READY = "kubernetes.daemonset.replicas.ready";
    private static final String RS_NAME = "kubernetes.replicaset.name";
    private static final String SERVICE_NAME = "kubernetes.service.name";
    private static final String PVC_NAME = "kubernetes.persistentvolumeclaim.name";
    private static final String VOLUME_NAME = "kubernetes.volume.name";
    private static final String VOLUME_USED = "kubernetes.volume.fs.used.bytes";
    private static final String VOLUME_CAPACITY = "kubernetes.volume.fs.capacity.bytes";

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex:metrics-*}")
    private String index;

    // ================================================================ list page

    /** One row per namespace. */
    public ServiceResponse getNamespaceList(String hostName, String st, String et) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Allocatable allocatable = allocatable(hostName, start, end);

        List<Map<String, Object>> rows = new ArrayList<>();
        collect(hostName, start, end, null).forEach((name, s) -> rows.add(listRow(name, s, allocatable)));
        return ok(rows);
    }

    private static Map<String, Object> listRow(String name, Stats s, Allocatable allocatable) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", name);
        row.put("cluster", null);
        row.put("phase", s.phase);
        row.put("status", s.podsUnhealthy > 0 ? "Warning" : "Healthy");
        row.put("podsUsed", s.podsRunning);
        row.put("podsTotal", s.podsTotal);
        row.put("deployments", s.deployments);
        row.put("services", s.services);
        row.put("cpu", s.hasUsage ? ratioPct(s.cpuNano / 1e9, allocatable.cpuCores) : null);
        row.put("memory", s.hasUsage ? ratioPct(s.memWs, allocatable.memoryBytes) : null);
        row.put("storage", null);                  // PVC usage cannot be tied to a PVC reliably
        row.put("restarts", s.restartsInRange);
        row.put("restartsTotal", s.restartsTotal);
        row.put("unhealthyPods", s.podsUnhealthy);
        row.put("cpuThrottling", null);            // not collected
        row.put("oomKills", null);                 // not collected
        row.put("alerts", null);                   // not collected
        row.put("alertLevel", null);
        return row;
    }

    // ================================================================ details page

    public ServiceResponse getNamespaceOverview(String hostName, String namespace, String st, String et)
            throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Instant from = statusFrom(start, end);

        Stats stats = collect(hostName, start, end, namespace).getOrDefault(namespace, new Stats());
        Allocatable allocatable = allocatable(hostName, start, end);

        // ---- header
        Map<String, Object> doc = EsLatest.latestDoc(client, index,
                query(hostName, start, end, namespace, DS_STATE_NAMESPACE));
        Double createdSec = num(path(doc, NS_CREATED));
        Instant created = createdSec == null ? null : Instant.ofEpochSecond(createdSec.longValue());
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("name", namespace);
        header.put("cluster", null);
        header.put("status", stats.phase != null ? stats.phase
                : (stats.podsTotal > 0 || stats.deployments > 0 ? "Active" : null));
        header.put("created", created == null ? null : created.toString());
        header.put("ageSeconds", created == null ? null : Duration.between(created, Instant.now()).getSeconds());
        Object labels = path(doc, "kubernetes.labels");
        if (!(labels instanceof Map<?, ?>)) {
            // state_namespace only covers some namespaces; every other state document carries the namespace labels
            Map<String, Object> anyDoc = EsLatest.latestDoc(client, index,
                    query(hostName, start, end, namespace, DS_STATE_POD, DS_STATE_DEPLOYMENT, DS_STATE_SERVICE));
            labels = path(anyDoc, "kubernetes.namespace_labels");
        }
        header.put("labels", labels instanceof Map<?, ?> ? labels : null);

        // ---- tables
        List<Map<String, Object>> workloads = loadWorkloads(hostName, namespace, start, end, from);
        List<Map<String, Object>> services = loadServices(hostName, namespace, start, end);
        List<Map<String, Object>> pvcs = loadPvcs(hostName, namespace, start, end, from);

        Map<String, Long> serviceTypes = new TreeMap<>();
        services.forEach(s -> serviceTypes.merge(String.valueOf(s.get("type")), 1L, Long::sum));
        Double pvcRequested = sum(pvcs, "capacityBytes");
        Double pvcUsed = sum(pvcs, "usedBytes");

        // ---- cards
        long deploymentsReady = workloads.stream()
                .filter(w -> "Deployment".equals(w.get("type")) && "Running".equals(w.get("status"))).count();
        long daemonSetsReady = workloads.stream()
                .filter(w -> "DaemonSet".equals(w.get("type")) && "Running".equals(w.get("status"))).count();
        Map<String, Object> cards = new LinkedHashMap<>();
        cards.put("pods", ratio(stats.podsRunning, stats.podsTotal));
        cards.put("deployments", ratio(deploymentsReady, stats.deployments));
        cards.put("statefulSets", null);           // not collected
        cards.put("daemonSets", ratio(daemonSetsReady, stats.daemonSets));
        cards.put("jobsCronJobs", null);           // not collected
        Map<String, Object> servicesCard = new LinkedHashMap<>();
        servicesCard.put("total", services.size());
        servicesCard.put("byType", serviceTypes);
        cards.put("services", servicesCard);
        Map<String, Object> pvcCard = new LinkedHashMap<>();
        pvcCard.put("total", pvcs.size());
        pvcCard.put("requestedBytes", pvcRequested);
        pvcCard.put("usedBytes", pvcUsed);
        cards.put("persistentVolumeClaims", pvcCard);

        // ---- breakdowns (current snapshot)
        Map<String, Object> cpu = new LinkedHashMap<>();
        cpu.put("usedNanocores", stats.hasUsage ? stats.cpuNano : null);
        cpu.put("allocatableCores", allocatable.cpuCores);
        cpu.put("usedPctOfAllocatable", stats.hasUsage ? ratioPct(stats.cpuNano / 1e9, allocatable.cpuCores) : null);
        cpu.put("userNanocores", null);
        cpu.put("systemNanocores", null);
        cpu.put("ioWaitNanocores", null);
        Map<String, Object> memory = new LinkedHashMap<>();
        memory.put("usedBytes", stats.hasUsage ? stats.memUsage : null);
        memory.put("workingSetBytes", stats.hasUsage ? stats.memWs : null);
        memory.put("allocatableBytes", allocatable.memoryBytes);
        memory.put("usedPctOfAllocatable", stats.hasUsage ? ratioPct(stats.memWs, allocatable.memoryBytes) : null);
        memory.put("cacheBytes", stats.hasUsage ? Math.max(0.0, stats.memUsage - stats.memWs) : null); // approximation
        memory.put("buffersBytes", null);
        memory.put("freeBytes", stats.hasUsage && allocatable.memoryBytes != null
                ? Math.max(0.0, allocatable.memoryBytes - stats.memUsage) : null);
        Map<String, Object> filesystem = new LinkedHashMap<>();
        filesystem.put("usedBytes", rootfsUsed(hostName, namespace, start, end));
        filesystem.put("availableBytes", null);
        filesystem.put("capacityBytes", null);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("namespace", header);
        result.put("cards", cards);
        result.put("restarts", Map.of("total", stats.restartsTotal, "inRange", stats.restartsInRange));
        result.put("cpu", cpu);
        result.put("memory", memory);
        result.put("filesystem", filesystem);
        result.put("workloads", workloads);
        result.put("services", services);
        result.put("persistentVolumeClaims", pvcs);
        result.put("quotas", null);   // not collected
        result.put("events", null);   // not collected
        return ok(result);
    }

    // ================================================================ usage time series

    public ServiceResponse getNamespaceUsage(String hostName, String namespace, String st, String et,
                                             String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        String interval = CommonUtils.getInterval(Duration.between(start, end), resolution).getFixedInterval();
        Allocatable allocatable = allocatable(hostName, start, end);

        Query q = query(hostName, start, end, namespace, DS_POD);
        Map<String, Double> cpu = EsLatest.sumLatestPerBucket(client, index, q, POD_NAME, POD_CPU, start, end, interval);
        Map<String, Double> mem = EsLatest.sumLatestPerBucket(client, index, q, POD_NAME, POD_MEM_WS, start, end, interval);
        Map<String, Double> rx = EsLatest.sumLatestPerBucket(client, index, q, POD_NAME, POD_RX, start, end, interval);
        Map<String, Double> tx = EsLatest.sumLatestPerBucket(client, index, q, POD_NAME, POD_TX, start, end, interval);
        Map<String, Long> pods = podsPerBucket(q, start, end, interval);

        Set<String> buckets = new TreeSet<>(cpu.keySet());
        buckets.addAll(mem.keySet());
        buckets.addAll(rx.keySet());
        buckets.addAll(tx.keySet());
        buckets.addAll(pods.keySet());

        double seconds = intervalSeconds(interval);
        List<Map<String, Object>> points = new ArrayList<>();
        String previous = null;
        for (String bucket : buckets) {
            Double c = cpu.get(bucket);
            Double m = mem.get(bucket);
            Map<String, Object> point = new HashMap<>();
            point.put("time_bucket", bucket);
            point.put("cpu_usage_nanocores", c);
            point.put("cpu_pct_of_allocatable", ratioPct(c == null ? null : c / 1e9, allocatable.cpuCores));
            point.put("memory_working_set_bytes", m);
            point.put("memory_pct_of_allocatable", ratioPct(m, allocatable.memoryBytes));
            point.put("pods", pods.get(bucket));
            point.put("network_rx_bytes_per_sec", previous == null ? null : rate(rx.get(bucket), rx.get(previous), seconds));
            point.put("network_tx_bytes_per_sec", previous == null ? null : rate(tx.get(bucket), tx.get(previous), seconds));
            points.add(point);
            previous = bucket;
        }
        List<Map<String, Object>> series = CommonUtils.fillMissingBuckets(points, start, end, interval);
        for (Map<String, Object> p : series) {
            for (String key : List.of("cpu_usage_nanocores", "cpu_pct_of_allocatable", "memory_working_set_bytes",
                    "memory_pct_of_allocatable", "pods", "network_rx_bytes_per_sec", "network_tx_bytes_per_sec")) {
                p.putIfAbsent(key, null);
            }
        }
        return ok(series);
    }

    /** Distinct pods reporting metrics in every bucket (used for the "Pods" chart). */
    private Map<String, Long> podsPerBucket(Query query, Instant start, Instant end, String interval)
            throws IOException {
        SearchResponse<Void> response = search(query, "by_time",
                dateHistrogram(interval, start, end, Map.of("pods", cardinality(POD_NAME))));
        Map<String, Long> result = new TreeMap<>();
        if (response.aggregations().containsKey("by_time")) {
            for (DateHistogramBucket bucket : response.aggregations().get("by_time").dateHistogram().buckets().array()) {
                result.put(CommonUtils.bucketKey(bucket.key(), interval),
                        bucket.aggregations().get("pods").cardinality().value());
            }
        }
        return result;
    }

    // ================================================================ per-namespace statistics

    private static final class Stats {
        String phase;
        long podsTotal;
        long podsRunning;
        long podsUnhealthy;
        long deployments;
        long daemonSets;
        long services;
        long pvcs;
        boolean hasUsage;
        double cpuNano;
        double memWs;
        double memUsage;
        double restartsTotal;
        double restartsInRange;
    }

    private record Allocatable(Double cpuCores, Double memoryBytes) {
    }

    /** namespace -> statistics. namespaceFilter == null means all namespaces. */
    private Map<String, Stats> collect(String hostName, Instant start, Instant end, String namespaceFilter)
            throws IOException {
        Instant from = statusFrom(start, end);
        Map<String, Stats> stats = new TreeMap<>();

        // namespaces and their phase (read from the documents: the flags are booleans)
        Map<String, Map<String, Object>> namespaces =
                currentDocs(hostName, start, end, namespaceFilter, DS_STATE_NAMESPACE, NAMESPACE);
        namespaces.forEach((name, doc) -> {
            Stats s = stats.computeIfAbsent(name, k -> new Stats());
            s.phase = "true".equalsIgnoreCase(str(path(doc, NS_TERMINATING))) ? "Terminating" : "Active";
        });

        // pods and their phase (latest state in the last minutes of the range)
        Map<String, Map<String, FieldValue>> pods = current(hostName, start, end, namespaceFilter, DS_STATE_POD,
                POD_NAME, true, POD_PHASE, NAMESPACE);
        for (Map<String, FieldValue> pod : pods.values()) {
            String ns = asString(pod.get(NAMESPACE));
            if (ns == null) {
                continue;
            }
            Stats s = stats.computeIfAbsent(ns, k -> new Stats());
            String phase = asString(pod.get(POD_PHASE));
            s.podsTotal++;
            if ("running".equalsIgnoreCase(phase)) {
                s.podsRunning++;
            }
            if (!"running".equalsIgnoreCase(phase) && !"succeeded".equalsIgnoreCase(phase)) {
                s.podsUnhealthy++;
            }
        }

        // deployments / daemonsets / services / pvcs per namespace
        Map<String, Aggregation> aggs = new LinkedHashMap<>();
        aggs.put("deployments", distinctPerNamespace(DS_STATE_DEPLOYMENT, DEP_NAME));
        aggs.put("daemonSets", distinctPerNamespace(DS_STATE_DAEMONSET, DS_NAME));
        aggs.put("services", distinctPerNamespace(DS_STATE_SERVICE, SERVICE_NAME));
        aggs.put("pvcs", distinctPerNamespace(DS_STATE_PVC, PVC_NAME));
        Query hostTime = hostTimeNamespace(hostName, start, end, namespaceFilter);
        SearchResponse<Void> counts = client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true)
                .size(0).query(hostTime).aggregations(aggs)), Void.class);
        distinctCounts(counts, "deployments").forEach((ns, n) -> stats.computeIfAbsent(ns, k -> new Stats()).deployments = n);
        distinctCounts(counts, "daemonSets").forEach((ns, n) -> stats.computeIfAbsent(ns, k -> new Stats()).daemonSets = n);
        distinctCounts(counts, "services").forEach((ns, n) -> stats.computeIfAbsent(ns, k -> new Stats()).services = n);
        distinctCounts(counts, "pvcs").forEach((ns, n) -> stats.computeIfAbsent(ns, k -> new Stats()).pvcs = n);

        // cpu / memory: latest value of every pod, summed per namespace
        Map<String, Map<String, FieldValue>> usage = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespaceFilter, DS_POD), POD_NAME, true,
                POD_CPU, POD_MEM_WS, POD_MEM_USAGE, NAMESPACE);
        for (Map<String, FieldValue> pod : usage.values()) {
            String ns = asString(pod.get(NAMESPACE));
            if (ns == null) {
                continue;
            }
            Stats s = stats.computeIfAbsent(ns, k -> new Stats());
            s.hasUsage = true;
            s.cpuNano += orZero(asDouble(pod.get(POD_CPU)));
            s.memWs += orZero(asDouble(pod.get(POD_MEM_WS)));
            s.memUsage += orZero(asDouble(pod.get(POD_MEM_USAGE)));
        }

        // restarts: per container latest counter (total) and max - min inside the range
        Aggregation byContainer = terms("container.id", MAX_ITEMS, Map.of(
                "last", latestAny(RESTARTS, NAMESPACE), "lo", min(RESTARTS), "hi", max(RESTARTS)));
        SearchResponse<Void> restarts = search(query(hostName, start, end, namespaceFilter, DS_STATE_CONTAINER),
                "containers", byContainer);
        if (restarts.aggregations().containsKey("containers")) {
            for (StringTermsBucket b : restarts.aggregations().get("containers").sterms().buckets().array()) {
                Map<String, FieldValue> v = latestOf(b.aggregations().get("last"));
                String ns = v == null ? null : asString(v.get(NAMESPACE));
                if (ns == null) {
                    continue;
                }
                Stats s = stats.computeIfAbsent(ns, k -> new Stats());
                s.restartsTotal += orZero(asDouble(v.get(RESTARTS)));
                s.restartsInRange += Math.max(0L, Math.round(finite(b.aggregations().get("hi").max().value())
                        - finite(b.aggregations().get("lo").min().value())));
            }
        }
        return stats;
    }

    private static Aggregation distinctPerNamespace(String dataset, String nameField) {
        return Aggregation.of(a -> a.filter(datasetFilter(dataset))
                .aggregations(Map.of("ns", terms(NAMESPACE, MAX_ITEMS, Map.of("d", cardinality(nameField))))));
    }

    private static Map<String, Long> distinctCounts(SearchResponse<Void> response, String key) {
        Map<String, Long> result = new HashMap<>();
        Aggregate aggregate = response.aggregations().get(key);
        if (aggregate == null || !aggregate.isFilter()) {
            return result;
        }
        for (StringTermsBucket b : aggregate.filter().aggregations().get("ns").sterms().buckets().array()) {
            result.put(b.key().stringValue(), b.aggregations().get("d").cardinality().value());
        }
        return result;
    }

    // ================================================================ tables

    /** Deployments and daemonsets of the namespace with replicas, pods, cpu and memory. */
    private List<Map<String, Object>> loadWorkloads(String hostName, String namespace, Instant start, Instant end,
                                                    Instant from) throws IOException {
        Map<String, Map<String, FieldValue>> deployments = current(hostName, start, end, namespace,
                DS_STATE_DEPLOYMENT, DEP_NAME, true, DEP_DESIRED, DEP_AVAILABLE);
        Map<String, Map<String, FieldValue>> daemonSets = current(hostName, start, end, namespace,
                DS_STATE_DAEMONSET, DS_NAME, true, DS_DESIRED, DS_READY);

        // pod -> replicaset (kubernetes.pod) and replicaset -> deployment (state_replicaset)
        Map<String, Map<String, FieldValue>> replicaSets = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespace, DS_STATE_REPLICASET), RS_NAME, true, DEP_NAME);
        Map<String, Map<String, FieldValue>> pods = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespace, DS_POD), POD_NAME, false, POD_CPU, POD_MEM_WS, RS_NAME);

        Map<String, double[]> perDeployment = new HashMap<>();   // pods, cpu, memory
        for (Map<String, FieldValue> pod : pods.values()) {
            String rs = asString(pod.get(RS_NAME));
            Map<String, FieldValue> rsDoc = rs == null ? null : replicaSets.get(rs);
            String deployment = rsDoc == null ? null : asString(rsDoc.get(DEP_NAME));
            if (deployment == null) {
                continue;
            }
            double[] acc = perDeployment.computeIfAbsent(deployment, k -> new double[3]);
            acc[0] += 1;
            acc[1] += orZero(asDouble(pod.get(POD_CPU)));
            acc[2] += orZero(asDouble(pod.get(POD_MEM_WS)));
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        deployments.forEach((name, v) -> {
            double desired = orZero(asDouble(v.get(DEP_DESIRED)));
            double available = orZero(asDouble(v.get(DEP_AVAILABLE)));
            double[] acc = perDeployment.get(name);
            Map<String, Object> row = workloadRow(name, "Deployment", available, desired, desired == available);
            row.put("pods", acc == null ? null : (long) acc[0]);
            row.put("cpuNanocores", acc == null ? null : acc[1]);
            row.put("memoryBytes", acc == null ? null : acc[2]);
            rows.add(row);
        });
        daemonSets.forEach((name, v) -> {
            double desired = orZero(asDouble(v.get(DS_DESIRED)));
            double ready = orZero(asDouble(v.get(DS_READY)));
            Map<String, Object> row = workloadRow(name, "DaemonSet", ready, desired, desired == ready);
            row.put("pods", (long) ready);
            row.put("cpuNanocores", null);     // pods carry no daemonset owner
            row.put("memoryBytes", null);
            rows.add(row);
        });
        rows.sort((a, b) -> String.valueOf(a.get("name")).compareTo(String.valueOf(b.get("name"))));
        return rows;
    }

    private static Map<String, Object> workloadRow(String name, String type, double ready, double desired,
                                                   boolean healthy) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", name);
        row.put("type", type);
        row.put("ready", (long) ready + "/" + (long) desired);
        row.put("status", healthy ? "Running" : "Degraded");
        row.put("ageSeconds", null);           // workload creation time is not collected
        return row;
    }

    private List<Map<String, Object>> loadServices(String hostName, String namespace, Instant start, Instant end)
            throws IOException {
        Map<String, Map<String, Object>> docs =
                currentDocs(hostName, start, end, namespace, DS_STATE_SERVICE, SERVICE_NAME);
        List<Map<String, Object>> rows = new ArrayList<>();
        docs.forEach((name, doc) -> {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("type", str(path(doc, "kubernetes.service.type")));
            row.put("clusterIp", str(path(doc, "kubernetes.service.cluster_ip")));
            row.put("externalIp", null);       // not collected
            row.put("ports", null);            // not collected
            row.put("ageSeconds", ageSeconds(str(path(doc, "kubernetes.service.created"))));
            rows.add(row);
        });
        rows.sort((a, b) -> String.valueOf(a.get("name")).compareTo(String.valueOf(b.get("name"))));
        return rows;
    }

    /** PVCs; used bytes only when a pod volume has the same name as the claim or its bound volume. */
    private List<Map<String, Object>> loadPvcs(String hostName, String namespace, Instant start, Instant end,
                                               Instant from) throws IOException {
        Map<String, Map<String, Object>> docs = currentDocs(hostName, start, end, namespace, DS_STATE_PVC, PVC_NAME);
        Map<String, Map<String, FieldValue>> volumes = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespace, DS_VOLUME), VOLUME_NAME, true, VOLUME_USED, VOLUME_CAPACITY);

        List<Map<String, Object>> rows = new ArrayList<>();
        docs.forEach((name, doc) -> {
            String volumeName = str(path(doc, "kubernetes.persistentvolumeclaim.volume_name"));
            Map<String, FieldValue> volume = volumes.containsKey(name) ? volumes.get(name)
                    : volumeName == null ? null : volumes.get(volumeName);
            Double capacity = num(path(doc, "kubernetes.persistentvolumeclaim.request_storage.bytes"));
            Double used = volume == null ? null : asDouble(volume.get(VOLUME_USED));
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", name);
            row.put("status", str(path(doc, "kubernetes.persistentvolumeclaim.phase")));
            row.put("capacityBytes", capacity);
            row.put("usedBytes", used);
            row.put("usedPct", ratioPct(used, capacity));
            row.put("storageClass", str(path(doc, "kubernetes.persistentvolumeclaim.storage_class")));
            row.put("accessMode", str(path(doc, "kubernetes.persistentvolumeclaim.access_mode")));
            row.put("ageSeconds", ageSeconds(str(path(doc, "kubernetes.persistentvolumeclaim.created"))));
            rows.add(row);
        });
        rows.sort((a, b) -> String.valueOf(a.get("name")).compareTo(String.valueOf(b.get("name"))));
        return rows;
    }

    private Double rootfsUsed(String hostName, String namespace, Instant start, Instant end) throws IOException {
        Map<String, Map<String, FieldValue>> containers = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespace, DS_CONTAINER), "container.id", true, ROOTFS_USED);
        if (containers.isEmpty()) {
            return null;
        }
        double total = 0;
        for (Map<String, FieldValue> c : containers.values()) {
            total += orZero(asDouble(c.get(ROOTFS_USED)));
        }
        return total;
    }

    private Allocatable allocatable(String hostName, Instant start, Instant end) throws IOException {
        Map<String, Map<String, FieldValue>> nodes = EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, null, DS_STATE_NODE), NODE_NAME, true, NODE_CPU_ALLOC, NODE_MEM_ALLOC);
        if (nodes.isEmpty()) {
            return new Allocatable(null, null);
        }
        double cpu = 0;
        double memory = 0;
        for (Map<String, FieldValue> node : nodes.values()) {
            cpu += orZero(asDouble(node.get(NODE_CPU_ALLOC)));
            memory += orZero(asDouble(node.get(NODE_MEM_ALLOC)));
        }
        return new Allocatable(cpu, memory);
    }

    // ================================================================ helpers

    /** host + dataset(s) + time range + optional namespace. */
    private static Query query(String hostName, Instant from, Instant to, String namespace, String... datasets) {
        Query namespaceFilter = termsFilter(NAMESPACE, namespace == null ? null : List.of(namespace));
        return Query.of(q -> q.bool(b -> {
            b.filter(hostFilter(hostName)).filter(datasetFilter(datasets)).filter(timerangeFilter(from, to));
            if (namespaceFilter != null) {
                b.filter(namespaceFilter);
            }
            return b;
        }));
    }

    private static Query hostTimeNamespace(String hostName, Instant from, Instant to, String namespace) {
        Query namespaceFilter = termsFilter(NAMESPACE, namespace == null ? null : List.of(namespace));
        return Query.of(q -> q.bool(b -> {
            b.filter(hostFilter(hostName)).filter(timerangeFilter(from, to));
            if (namespaceFilter != null) {
                b.filter(namespaceFilter);
            }
            return b;
        }));
    }

    /** Latest values per entity in the current-state window; the whole range when that window is empty. */
    private Map<String, Map<String, FieldValue>> current(String hostName, Instant start, Instant end, String namespace,
                                                         String dataset, String entityField, boolean requireAll, String... fields) throws IOException {
        Map<String, Map<String, FieldValue>> rows = EsLatest.latestPerEntity(client, index,
                query(hostName, statusFrom(start, end), end, namespace, dataset), entityField, requireAll, fields);
        return !rows.isEmpty() ? rows : EsLatest.latestPerEntity(client, index,
                query(hostName, start, end, namespace, dataset), entityField, requireAll, fields);
    }

    private Map<String, Map<String, Object>> currentDocs(String hostName, Instant start, Instant end,
                                                         String namespace, String dataset, String keyPath) throws IOException {
        Map<String, Map<String, Object>> docs = EsLatest.latestDocsByKey(client, index,
                query(hostName, statusFrom(start, end), end, namespace, dataset), keyPath, MAX_ITEMS);
        return !docs.isEmpty() ? docs : EsLatest.latestDocsByKey(client, index,
                query(hostName, start, end, namespace, dataset), keyPath, MAX_ITEMS);
    }

    private SearchResponse<Void> search(Query query, String aggName, Aggregation aggregation) throws IOException {
        return client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true).size(0)
                .query(query).aggregations(aggName, aggregation)), Void.class);
    }

    /** Start of the "current state" window: the last minutes before et, but never after now. */
    private static Instant statusFrom(Instant start, Instant end) {
        Instant now = Instant.now();
        Instant reference = end.isAfter(now) ? now : end;
        Instant windowStart = reference.minus(STATUS_WINDOW);
        return windowStart.isBefore(start) ? start : windowStart;
    }

    private static Long ageSeconds(String isoTime) {
        if (isoTime == null) {
            return null;
        }
        try {
            return Duration.between(Instant.parse(isoTime), Instant.now()).getSeconds();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static double orZero(Double value) {
        return value == null ? 0.0 : value;
    }

    private static Map<String, Object> ratio(long part, long total) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("ready", part);
        r.put("total", total);
        return r;
    }

    private static Double ratioPct(Double part, Double whole) {
        return part == null || whole == null || whole <= 0 ? null : Math.round(part / whole * 10000.0) / 100.0;
    }

    private static Double sum(List<Map<String, Object>> rows, String key) {
        Double total = null;
        for (Map<String, Object> row : rows) {
            if (row.get(key) instanceof Number n) {
                total = (total == null ? 0.0 : total) + n.doubleValue();
            }
        }
        return total;
    }

    /** Bytes per second between two cumulative sums (null when a pod left and the sum went down). */
    private static Double rate(Double current, Double previous, double seconds) {
        if (current == null || previous == null || seconds <= 0 || current < previous) {
            return null;
        }
        return Math.round((current - previous) / seconds * 100.0) / 100.0;
    }

    private static ServiceResponse ok(Object data) {
        return new ServiceResponse(data, null, ServiceResponse.STATUS_SUCCESS);
    }
}
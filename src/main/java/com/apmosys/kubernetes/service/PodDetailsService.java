package com.apmosys.kubernetes.service;

import static com.apmosys.kubernetes.util.EsLatest.asDouble;
import static com.apmosys.kubernetes.util.EsLatest.asString;
import static com.apmosys.kubernetes.util.EsLatest.finite;
import static com.apmosys.kubernetes.util.EsLatest.latestAny;
import static com.apmosys.kubernetes.util.EsLatest.intervalSeconds;
import static com.apmosys.kubernetes.util.EsLatest.latestOf;
import static com.apmosys.kubernetes.util.EsLatest.num;
import static com.apmosys.kubernetes.util.EsLatest.path;
import static com.apmosys.kubernetes.util.EsLatest.str;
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

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import com.apmosys.kubernetes.util.ServiceResponse;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

/**
 * Pod details page: overview (header, cards, containers, memory, volumes) and usage time series.
 * Anything that is not in the database comes back as null so the frontend can render "-".
 */
@Service
@RequiredArgsConstructor
public class PodDetailsService {

    private static final int MAX_ITEMS = 100;
    private static final int MAX_DOCS = 1000;

    private static final String DS_POD = "kubernetes.pod";
    private static final String DS_STATE_POD = "kubernetes.state_pod";
    private static final String DS_CONTAINER = "kubernetes.container";
    private static final String DS_STATE_CONTAINER = "kubernetes.state_container";
    private static final String DS_VOLUME = "kubernetes.volume";
    private static final String DS_STATE_REPLICASET = "kubernetes.state_replicaset";

    // kubernetes.state_container
    private static final String C_PHASE = "kubernetes.container.status.phase";
    private static final String C_READY = "kubernetes.container.status.ready";
    private static final String C_RESTARTS = "kubernetes.container.status.restarts";
    private static final String C_CPU_REQUEST = "kubernetes.container.cpu.request.cores";
    private static final String C_CPU_LIMIT = "kubernetes.container.cpu.limit.cores";
    private static final String C_MEM_REQUEST = "kubernetes.container.memory.request.bytes";
    private static final String C_MEM_LIMIT = "kubernetes.container.memory.limit.bytes";
    private static final String C_IMAGE = "container.image.name";
    // kubernetes.container
    private static final String C_CPU_USAGE = "kubernetes.container.cpu.usage.nanocores";
    private static final String C_CPU_LIMIT_PCT = "kubernetes.container.cpu.usage.limit.pct";
    private static final String C_MEM_USAGE = "kubernetes.container.memory.usage.bytes";
    private static final String C_MEM_WS = "kubernetes.container.memory.workingset.bytes";
    private static final String C_MEM_RSS = "kubernetes.container.memory.rss.bytes";
    private static final String C_MEM_LIMIT_PCT = "kubernetes.container.memory.usage.limit.pct";
    private static final String C_ROOTFS_USED = "kubernetes.container.rootfs.used.bytes";
    private static final String C_ROOTFS_CAP = "kubernetes.container.rootfs.capacity.bytes";
    // kubernetes.pod
    private static final String P_CPU_USAGE = "kubernetes.pod.cpu.usage.nanocores";
    private static final String P_CPU_NODE_PCT = "kubernetes.pod.cpu.usage.node.pct";
    private static final String P_MEM_USAGE = "kubernetes.pod.memory.usage.bytes";
    private static final String P_MEM_WS = "kubernetes.pod.memory.working_set.bytes";
    private static final String P_MEM_RSS = "kubernetes.pod.memory.rss.bytes";
    private static final String P_MEM_AVAILABLE = "kubernetes.pod.memory.available.bytes";
    private static final String P_MEM_NODE_PCT = "kubernetes.pod.memory.usage.node.pct";
    private static final String P_RX = "kubernetes.pod.network.rx.bytes";
    private static final String P_TX = "kubernetes.pod.network.tx.bytes";

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex:metrics-*}")
    private String index;

    // ================================================================ overview

    public ServiceResponse getPodOverview(String hostName, String namespace, String pod, String st, String et)
            throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Object> statePod = latestDoc(podQuery(hostName, start, end, namespace, pod, DS_STATE_POD));
        Map<String, Object> podDoc = latestDoc(podQuery(hostName, start, end, namespace, pod, DS_POD));
        List<Map<String, Object>> containers = loadContainers(hostName, namespace, pod, start, end, true);

        Double cpuRequest = sum(containers, "cpuRequestCores");
        Double cpuLimit = sumIfAll(containers, "cpuLimitCores");
        Double memRequest = sum(containers, "memoryRequestBytes");
        Double memLimit = sumIfAll(containers, "memoryLimitBytes");

        // ---- header
        String replicaSet = firstNonNull(str(path(statePod, "kubernetes.replicaset.name")),
                str(path(podDoc, "kubernetes.replicaset.name")));
        Map<String, Object> workload = new LinkedHashMap<>();
        workload.put("name", null);
        workload.put("type", null);
        workload.put("replicaSet", replicaSet);
        if (replicaSet != null) {
            Query rsQuery = Query.of(q -> q.bool(b -> b.filter(hostFilter(hostName))
                    .filter(datasetFilter(DS_STATE_REPLICASET)).filter(timerangeFilter(start, end))
                    .filter(termsFilter("kubernetes.namespace", List.of(namespace)))
                    .filter(termsFilter("kubernetes.replicaset.name", List.of(replicaSet)))));
            String deployment = str(path(latestDoc(rsQuery), "kubernetes.deployment.name"));
            workload.put("name", deployment != null ? deployment : replicaSet.replaceFirst("-[a-z0-9]+$", ""));
            workload.put("type", "Deployment");
        }

        String started = str(path(podDoc, "kubernetes.pod.start_time"));
        Long ageSeconds = null;
        try {
            ageSeconds = started == null ? null : Duration.between(Instant.parse(started), Instant.now()).getSeconds();
        } catch (RuntimeException e) {
            ageSeconds = null;
        }

        Map<String, Object> node = new LinkedHashMap<>();
        node.put("name", firstNonNull(str(path(statePod, "kubernetes.node.name")), str(path(podDoc, "kubernetes.node.name"))));
        node.put("ip", str(path(statePod, "kubernetes.pod.host_ip")));

        Map<String, Object> status = new LinkedHashMap<>();
        status.put("phase", str(path(statePod, "kubernetes.pod.status.phase")));
        status.put("ready", str(path(statePod, "kubernetes.pod.status.ready")));
        status.put("scheduled", str(path(statePod, "kubernetes.pod.status.scheduled")));
        status.put("readyTime", str(path(statePod, "kubernetes.pod.status.ready_time")));

        // ---- containers summary and restarts
        long readyContainers = containers.stream().filter(c -> Boolean.TRUE.equals(c.get("ready"))).count();
        Map<String, Object> containersSummary = new LinkedHashMap<>();
        containersSummary.put("ready", readyContainers);
        containersSummary.put("total", containers.size());

        Map<String, Object> restarts = new LinkedHashMap<>();
        restarts.put("total", sum(containers, "restarts"));
        restarts.put("inRange", sum(containers, "restartsInRange"));

        // ---- cpu
        Double cpuUsage = num(path(podDoc, P_CPU_USAGE));
        Map<String, Object> cpu = new LinkedHashMap<>();
        cpu.put("requestCores", cpuRequest);
        cpu.put("limitCores", cpuLimit);
        cpu.put("usageNanocores", cpuUsage);
        cpu.put("usagePctOfRequest", ratioPct(cpuUsage == null ? null : cpuUsage / 1e9, cpuRequest));
        cpu.put("usagePctOfLimit", ratioPct(cpuUsage == null ? null : cpuUsage / 1e9, cpuLimit));
        cpu.put("usagePctOfNode", pct100(num(path(podDoc, P_CPU_NODE_PCT))));
        Map<String, Object> cpuBreakdown = new LinkedHashMap<>();
        cpuBreakdown.put("userNanocores", null);
        cpuBreakdown.put("systemNanocores", null);
        cpuBreakdown.put("ioWaitNanocores", null);
        cpu.put("breakdown", cpuBreakdown);

        // ---- memory
        Double memUsage = num(path(podDoc, P_MEM_USAGE));
        Double memWorkingSet = num(path(podDoc, P_MEM_WS));
        Double cache = memUsage == null || memWorkingSet == null ? null : Math.max(0.0, memUsage - memWorkingSet);
        Double free = memRequest == null || memUsage == null ? null : Math.max(0.0, memRequest - memUsage);
        Map<String, Object> memBreakdown = new LinkedHashMap<>();
        memBreakdown.put("usedBytes", memUsage);
        memBreakdown.put("cacheBytes", cache);          // approximation: usage - working set
        memBreakdown.put("buffersBytes", null);          // not collected
        memBreakdown.put("freeBytes", free);             // request - usage
        Map<String, Object> memory = new LinkedHashMap<>();
        memory.put("requestBytes", memRequest);
        memory.put("limitBytes", memLimit);
        memory.put("usageBytes", memUsage);
        memory.put("workingSetBytes", memWorkingSet);
        memory.put("rssBytes", num(path(podDoc, P_MEM_RSS)));
        memory.put("availableBytes", num(path(podDoc, P_MEM_AVAILABLE)));
        memory.put("usagePctOfRequest", ratioPct(memWorkingSet, memRequest));
        memory.put("usagePctOfLimit", ratioPct(memWorkingSet, memLimit));
        memory.put("usagePctOfNode", pct100(num(path(podDoc, P_MEM_NODE_PCT))));
        memory.put("breakdown", memBreakdown);

        // ---- filesystem (sum of container root filesystems)
        Map<String, Object> filesystem = new LinkedHashMap<>();
        Double fsUsed = sum(containers, "rootfsUsedBytes");
        Double fsCapacity = sum(containers, "rootfsCapacityBytes");
        filesystem.put("usedBytes", fsUsed);
        filesystem.put("capacityBytes", fsCapacity);
        filesystem.put("usedPct", ratioPct(fsUsed, fsCapacity));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("podName", pod);
        result.put("namespace", namespace);
        result.put("workload", workload);
        result.put("node", node);
        result.put("podIp", str(path(podDoc, "kubernetes.pod.ip")));
        result.put("created", started);
        result.put("ageSeconds", ageSeconds);
        result.put("status", status);
        result.put("containersSummary", containersSummary);
        result.put("restarts", restarts);
        result.put("cpu", cpu);
        result.put("memory", memory);
        result.put("filesystem", filesystem);
        result.put("containers", containers);
        result.put("volumes", loadVolumes(hostName, namespace, pod, start, end));
        result.put("processes", null);   // not collected
        result.put("events", null);      // not collected
        return ok(result);
    }

    // ================================================================ usage time series

    public ServiceResponse getPodUsage(String hostName, String namespace, String pod, String st, String et,
                                       String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        String interval = CommonUtils.getInterval(Duration.between(start, end), resolution).getFixedInterval();

        List<Map<String, Object>> containers = loadContainers(hostName, namespace, pod, start, end, false);
        Double cpuRequest = sum(containers, "cpuRequestCores");
        Double cpuLimit = sumIfAll(containers, "cpuLimitCores");
        Double memRequest = sum(containers, "memoryRequestBytes");
        Double memLimit = sumIfAll(containers, "memoryLimitBytes");

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("cpu", avgOf(P_CPU_USAGE));
        metrics.put("memWs", avgOf(P_MEM_WS));
        metrics.put("memUsage", avgOf(P_MEM_USAGE));
        metrics.put("rx", max(P_RX));
        metrics.put("tx", max(P_TX));

        SearchResponse<Void> response = search(podQuery(hostName, start, end, namespace, pod, DS_POD), "by_time",
                dateHistrogram(interval, start, end, metrics));

        List<Map<String, Object>> points = new ArrayList<>();
        if (response.aggregations().containsKey("by_time")) {
            double seconds = intervalSeconds(interval);
            Double prevRx = null;
            Double prevTx = null;
            for (DateHistogramBucket bucket : response.aggregations().get("by_time").dateHistogram().buckets().array()) {
                Double cpu = valueOf(bucket.aggregations().get("cpu"));
                Double memWs = valueOf(bucket.aggregations().get("memWs"));
                Double memUsage = valueOf(bucket.aggregations().get("memUsage"));
                Double rx = valueOf(bucket.aggregations().get("rx"));
                Double tx = valueOf(bucket.aggregations().get("tx"));

                Map<String, Object> point = new HashMap<>();
                point.put("time_bucket", CommonUtils.bucketKey(bucket.key(), interval));
                point.put("cpu_usage_nanocores", cpu);
                point.put("cpu_usage_pct_of_request", ratioPct(cpu == null ? null : cpu / 1e9, cpuRequest));
                point.put("memory_working_set_bytes", memWs);
                point.put("memory_usage_bytes", memUsage);
                point.put("memory_usage_pct_of_request", ratioPct(memWs, memRequest));
                point.put("network_rx_bytes_per_sec", rate(rx, prevRx, seconds));
                point.put("network_tx_bytes_per_sec", rate(tx, prevTx, seconds));
                points.add(point);
                if (rx != null) {
                    prevRx = rx;
                }
                if (tx != null) {
                    prevTx = tx;
                }
            }
        }
        List<Map<String, Object>> series = CommonUtils.fillMissingBuckets(points, start, end, interval);
        for (Map<String, Object> p : series) {
            for (String key : List.of("cpu_usage_nanocores", "cpu_usage_pct_of_request", "memory_working_set_bytes",
                    "memory_usage_bytes", "memory_usage_pct_of_request", "network_rx_bytes_per_sec",
                    "network_tx_bytes_per_sec")) {
                p.putIfAbsent(key, null);
            }
        }

        Map<String, Object> cpuLines = new LinkedHashMap<>();
        cpuLines.put("requestCores", cpuRequest);
        cpuLines.put("limitCores", cpuLimit);
        cpuLines.put("requestsLinePct", cpuRequest == null ? null : 100.0);
        cpuLines.put("limitsLinePct", ratioPct(cpuLimit, cpuRequest));
        Map<String, Object> memLines = new LinkedHashMap<>();
        memLines.put("requestBytes", memRequest);
        memLines.put("limitBytes", memLimit);
        memLines.put("requestsLinePct", memRequest == null ? null : 100.0);
        memLines.put("limitsLinePct", ratioPct(memLimit, memRequest));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("cpu", cpuLines);
        result.put("memory", memLines);
        result.put("series", series);
        return ok(result);
    }

    // ================================================================ loaders

    /** One row per container: spec/status from state_container, plus usage from kubernetes.container if asked. */
    private List<Map<String, Object>> loadContainers(String hostName, String namespace, String pod, Instant start,
                                                     Instant end, boolean withUsage) throws IOException {
        Map<String, Map<String, Object>> rows = new LinkedHashMap<>();

        Aggregation specAgg = terms("kubernetes.container.name", MAX_ITEMS, Map.of(
                "latest", latestAny(C_PHASE, C_RESTARTS, C_CPU_REQUEST, C_CPU_LIMIT, C_MEM_REQUEST,
                        C_MEM_LIMIT, C_IMAGE),
                "lo", min(C_RESTARTS),
                "hi", max(C_RESTARTS)));
        SearchResponse<Void> spec = search(podQuery(hostName, start, end, namespace, pod, DS_STATE_CONTAINER),
                "containers", specAgg);
        // ready is a boolean field: read it from the newest documents instead of top_metrics
        Map<String, Map<String, Object>> specDocs = EsLatest.latestDocsByKey(client, index,
                podQuery(hostName, start, end, namespace, pod, DS_STATE_CONTAINER), "kubernetes.container.name", MAX_DOCS);
        if (spec.aggregations().containsKey("containers")) {
            for (StringTermsBucket b : spec.aggregations().get("containers").sterms().buckets().array()) {
                Map<String, FieldValue> v = latestOf(b.aggregations().get("latest"));
                Map<String, Object> row = newRow(b.key().stringValue());
                row.put("image", text(v, C_IMAGE));
                row.put("state", text(v, C_PHASE));
                Map<String, Object> specDoc = specDocs.get(b.key().stringValue());
                String ready = specDoc == null ? null : str(path(specDoc, C_READY));
                row.put("ready", ready == null ? null : Boolean.parseBoolean(ready));
                row.put("restarts", dbl(v, C_RESTARTS));
                double hi = finite(b.aggregations().get("hi").max().value());
                double lo = finite(b.aggregations().get("lo").min().value());
                row.put("restartsInRange", (double) Math.max(0L, Math.round(hi - lo)));
                row.put("cpuRequestCores", dbl(v, C_CPU_REQUEST));
                row.put("cpuLimitCores", dbl(v, C_CPU_LIMIT));
                row.put("memoryRequestBytes", dbl(v, C_MEM_REQUEST));
                row.put("memoryLimitBytes", dbl(v, C_MEM_LIMIT));
                rows.put(b.key().stringValue(), row);
            }
        }

        if (withUsage) {
            Aggregation usageAgg = terms("kubernetes.container.name", MAX_ITEMS, Map.of(
                    "latest", latestAny(C_CPU_USAGE, C_CPU_LIMIT_PCT, C_MEM_USAGE, C_MEM_WS, C_MEM_RSS,
                            C_MEM_LIMIT_PCT, C_ROOTFS_USED, C_ROOTFS_CAP)));
            SearchResponse<Void> usage = search(podQuery(hostName, start, end, namespace, pod, DS_CONTAINER),
                    "containers", usageAgg);
            if (usage.aggregations().containsKey("containers")) {
                for (StringTermsBucket b : usage.aggregations().get("containers").sterms().buckets().array()) {
                    Map<String, FieldValue> v = latestOf(b.aggregations().get("latest"));
                    Map<String, Object> row = rows.computeIfAbsent(b.key().stringValue(), PodDetailsService::newRow);
                    row.put("cpuUsageNanocores", dbl(v, C_CPU_USAGE));
                    row.put("cpuUsagePctOfLimit", pct100(dbl(v, C_CPU_LIMIT_PCT)));
                    row.put("memoryUsageBytes", dbl(v, C_MEM_USAGE));
                    row.put("memoryWorkingSetBytes", dbl(v, C_MEM_WS));
                    row.put("memoryRssBytes", dbl(v, C_MEM_RSS));
                    row.put("memoryUsagePctOfLimit", pct100(dbl(v, C_MEM_LIMIT_PCT)));
                    row.put("rootfsUsedBytes", dbl(v, C_ROOTFS_USED));
                    row.put("rootfsCapacityBytes", dbl(v, C_ROOTFS_CAP));
                }
            }
        }
        return new ArrayList<>(rows.values());
    }

    /** Volumes of the pod with filesystem usage. Mount path, type, source and read-only are not collected (null). */
    private List<Map<String, Object>> loadVolumes(String hostName, String namespace, String pod, Instant start,
                                                  Instant end) throws IOException {
        Aggregation agg = terms("kubernetes.volume.name", MAX_ITEMS, Map.of("latest", latestAny(
                "kubernetes.volume.fs.used.bytes", "kubernetes.volume.fs.capacity.bytes",
                "kubernetes.volume.fs.available.bytes", "kubernetes.volume.fs.used.pct")));
        SearchResponse<Void> response = search(podQuery(hostName, start, end, namespace, pod, DS_VOLUME), "volumes", agg);

        List<Map<String, Object>> volumes = new ArrayList<>();
        if (response.aggregations().containsKey("volumes")) {
            for (StringTermsBucket b : response.aggregations().get("volumes").sterms().buckets().array()) {
                Map<String, FieldValue> v = latestOf(b.aggregations().get("latest"));
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("name", b.key().stringValue());
                row.put("path", null);
                row.put("type", null);
                row.put("source", null);
                row.put("readOnly", null);
                row.put("usedBytes", dbl(v, "kubernetes.volume.fs.used.bytes"));
                row.put("capacityBytes", dbl(v, "kubernetes.volume.fs.capacity.bytes"));
                row.put("availableBytes", dbl(v, "kubernetes.volume.fs.available.bytes"));
                row.put("usedPct", pct100(dbl(v, "kubernetes.volume.fs.used.pct")));
                volumes.add(row);
            }
        }
        return volumes;
    }

    // ================================================================ query helpers

    private static Query podQuery(String hostName, Instant from, Instant to, String namespace, String pod,
                                  String... datasets) {
        return Query.of(q -> q.bool(b -> b
                .filter(hostFilter(hostName))
                .filter(datasetFilter(datasets))
                .filter(timerangeFilter(from, to))
                .filter(termsFilter("kubernetes.namespace", List.of(namespace)))
                .filter(termsFilter("kubernetes.pod.name", List.of(pod)))));
    }

    private SearchResponse<Void> search(Query query, String aggName, Aggregation aggregation) throws IOException {
        return client.search(SearchRequest.of(s -> s.index(index).ignoreUnavailable(true).size(0)
                .query(query).aggregations(aggName, aggregation)), Void.class);
    }

    private Map<String, Object> latestDoc(Query query) throws IOException {
        return EsLatest.latestDoc(client, index, query);
    }

    private static Aggregation avgOf(String field) {
        return Aggregation.of(a -> a.avg(v -> v.field(field)));
    }

    // ================================================================ small helpers

    private static Map<String, Object> newRow(String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("name", name);
        return row;
    }

    private static Double dbl(Map<String, FieldValue> values, String field) {
        return values == null ? null : asDouble(values.get(field));
    }

    private static String text(Map<String, FieldValue> values, String field) {
        return values == null ? null : asString(values.get(field));
    }

    /** Fractions from Metricbeat (0.25) -> percent (25.0). */
    private static Double pct100(Double fraction) {
        return fraction == null ? null : round2(fraction * 100.0);
    }

    private static Double ratioPct(Double part, Double whole) {
        return part == null || whole == null || whole <= 0 ? null : round2(part / whole * 100.0);
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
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

    /** Sum only when every container has the value (a pod limit is meaningless if one container has none). */
    private static Double sumIfAll(List<Map<String, Object>> rows, String key) {
        if (rows.isEmpty()) {
            return null;
        }
        for (Map<String, Object> row : rows) {
            if (!(row.get(key) instanceof Number)) {
                return null;
            }
        }
        return sum(rows, key);
    }

    private static Double valueOf(Aggregate aggregate) {
        if (aggregate == null) {
            return null;
        }
        double value;
        if (aggregate.isAvg()) {
            value = aggregate.avg().value();
        } else if (aggregate.isMax()) {
            value = aggregate.max().value();
        } else {
            return null;
        }
        return Double.isNaN(value) || Double.isInfinite(value) ? null : value;
    }

    /** Bytes per second between two cumulative counter readings (null on the first bucket or after a reset). */
    private static Double rate(Double current, Double previous, double seconds) {
        if (current == null || previous == null || seconds <= 0 || current < previous) {
            return null;
        }
        return round2((current - previous) / seconds);
    }

    @SafeVarargs
    private static <T> T firstNonNull(T... values) {
        for (T v : values) {
            if (v != null) {
                return v;
            }
        }
        return null;
    }

    private static ServiceResponse ok(Object data) {
        return new ServiceResponse(data, null, ServiceResponse.STATUS_SUCCESS);
    }
}
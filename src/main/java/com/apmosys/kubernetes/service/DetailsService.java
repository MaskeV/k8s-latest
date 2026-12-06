package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import com.apmosys.kubernetes.service.table.*;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.EsLatest;
import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

import static com.apmosys.kubernetes.util.EsLatest.*;
import static com.apmosys.kubernetes.util.TableHelper.*;

/**
 * Header + summary data of the details pages (pod, namespace, node, workload).
 * Values the data does not contain are null. Values that can be derived are calculated:
 *  - request / limit of a pod, workload, namespace or node = sum over its containers
 *    (kubernetes.container.cpu.request.cores, cpu.limit.cores, memory.request.bytes, memory.limit.bytes)
 *  - limit coverage ("2/3") says how many containers define a limit; a sum of partly defined limits is a lower bound
 *  - usage % of request / limit / allocatable, memory cache = usage - rss, free = limit (or request) - working set
 *  - QoS class from requests and limits, OOM kills from kubernetes.container.status.last_terminated_reason
 */
@Service
@RequiredArgsConstructor
public class DetailsService {

    private final ElasticsearchClient client;
    private final PodTableService podTableService;
    private final ContainerTableService containerTableService;
    private final NodeTableService nodeTableService;
    private final PvcTableService pvcTableService;
    private final WorkloadStateService workloadStateService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    private static final Duration CURRENT = Duration.ofMinutes(5);

    /* ================================================= pod ================================================= */

    public Map<String, Object> getPodDetails(Scope scope, String st, String et, String namespace, String pod)
            throws IOException {
        List<String> namespaces = List.of(namespace);
        List<String> pods = List.of(pod);

        Map<String, Object> row = podTableService.getPods(scope, st, et, namespaces, pods).stream()
                .findFirst().orElse(Map.of());
        List<Map<String, Object>> containers = containerTableService.getContainers(scope, st, et, namespaces, pods);
        Map<String, Object> stateDoc = currentDoc(scope, st, et, "kubernetes.state_pod", namespaces, pods);

        String owner = workloadStateService.podOwners(scope, st, et, namespaces)
                .get(id(Map.of("namespace", namespace, "name", pod), "namespace", "name"));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", pod);
        result.put("namespace", namespace);
        result.put("node", row.get("node"));
        result.put("status", row.get("status"));
        result.put("ip", row.get("ip"));
        result.put("hostIp", str(path(stateDoc, "kubernetes.pod.host_ip")));
        result.put("created", row.get("startTime"));
        result.put("ageSeconds", ageSeconds(row.get("startTime")));
        result.put("owner", owner(owner));
        result.put("qosClass", qosClass(containers));
        result.put("labels", path(stateDoc, "kubernetes.labels") instanceof Map<?, ?> labels ? labels : null);
        result.put("containers", Map.of("ready", containers.stream().filter(c -> Boolean.TRUE.equals(c.get("ready"))).count(),
                "total", containers.size()));
        result.putAll(usageBlocks(scope, st, et, namespaces, pods, containers, List.of(row), null, null));
        result.put("restarts", restarts(scope, st, et, namespaces, pods, containers));
        result.put("volumes", podTableService.getPodVolumes(scope, st, et, namespaces, pods));
        result.put("processes", null);   // not collected
        result.put("events", null);      // not collected
        return result;
    }

    /* ============================================== namespace ============================================== */

    public Map<String, Object> getNamespaceDetails(Scope scope, String st, String et, String namespace)
            throws IOException {
        List<String> namespaces = List.of(namespace);
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, namespaces, null);
        List<Map<String, Object>> containers = containerTableService.getContainers(scope, st, et, namespaces, null);
        List<Map<String, Object>> states = nodeTableService.nodeStates(scope, st, et);

        Map<String, Object> doc = currentDoc(scope, st, et, "kubernetes.state_namespace", namespaces, null);
        Object labels = path(doc, "kubernetes.labels");
        if (!(labels instanceof Map<?, ?>)) {
            // state_namespace only covers some namespaces; every state_pod document carries the namespace labels
            labels = path(currentDoc(scope, st, et, "kubernetes.state_pod", namespaces, null), "kubernetes.namespace_labels");
        }
        Double createdSec = number(path(doc, "kubernetes.state_namespace.created.sec"));
        String created = createdSec == null ? null : Instant.ofEpochSecond(createdSec.longValue()).toString();
        boolean terminating = "true".equalsIgnoreCase(str(path(doc, "kubernetes.state_namespace.status.terminating")));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", namespace);
        result.put("status", terminating ? "Terminating" : (pods.isEmpty() && doc.isEmpty() ? null : "Active"));
        result.put("created", created);
        result.put("ageSeconds", ageSeconds(created));
        result.put("labels", labels instanceof Map<?, ?> ? labels : null);
        result.put("pods", Map.of("total", pods.size(),
                "running", pods.stream().filter(p -> "Running".equals(p.get("status"))).count(),
                "unhealthy", pods.stream().filter(p -> !"Running".equals(p.get("status")) && !"Succeeded".equals(p.get("status"))).count()));
        result.putAll(usageBlocks(scope, st, et, namespaces, null, containers, pods,
                sum(states, "cpuAllocatable"), sum(states, "memoryAllocatable")));
        result.put("restarts", restarts(scope, st, et, namespaces, null, containers));

        List<Map<String, Object>> pvcs = pvcTableService.getPvcs(scope, st, et, namespaces);
        Map<String, Object> storage = new LinkedHashMap<>();
        storage.put("pvcs", pvcs.size());
        storage.put("requestedBytes", sum(pvcs, "capacityBytes"));
        storage.put("usedBytes", sum(pvcs, "usedBytes"));
        result.put("storage", storage);
        result.put("quotas", null);   // not collected
        result.put("events", null);   // not collected
        return result;
    }

    /* ================================================ node ================================================= */

    /** scope = node scope (resolver.node). */
    public Map<String, Object> getNodeDetails(Scope scope, String st, String et) throws IOException {
        Map<String, Object> state = nodeTableService.nodeStates(scope, st, et).stream().findFirst().orElse(Map.of());
        List<Map<String, Object>> pods = podTableService.getPods(scope, st, et, null, null);
        List<Map<String, Object>> containers = containerTableService.getContainers(scope, st, et, null, null);
        Map<String, Object> stateDoc = currentDoc(scope, st, et, "kubernetes.state_node", null, null);
        Map<String, Object> nodeDoc = latestDoc(client, index, tableQuery(scope, CommonUtils.parseInstant(st),
                CommonUtils.parseInstant(et), "kubernetes.node", null, null));

        Double cpuAllocatable = number(state.get("cpuAllocatable"));
        Double memoryAllocatable = number(state.get("memoryAllocatable"));
        Double cpuUsage = number(path(nodeDoc, "kubernetes.node.cpu.usage.nanocores"));
        Double memUsage = number(path(nodeDoc, "kubernetes.node.memory.usage.bytes"));
        Double memWorkingSet = number(path(nodeDoc, "kubernetes.node.memory.workingset.bytes"));
        Double memRss = number(path(nodeDoc, "kubernetes.node.memory.rss.bytes"));
        List<Map<String, Object>> live = containers.stream().filter(c -> !"Terminated".equals(c.get("state"))
                && !"init".equals(c.get("type"))).toList();
        Map<String, Object> req = resources(live);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", state.get("name"));
        result.put("status", state.get("ready") == null ? null : (isTrue(state.get("ready")) ? "Ready" : "NotReady"));
        result.put("version", state.get("version"));
        result.put("role", state.get("role"));
        result.put("os", str(path(stateDoc, "host.os.name")));
        result.put("osVersion", str(path(stateDoc, "host.os.version")));
        result.put("kernel", str(path(stateDoc, "host.os.kernel")));
        result.put("architecture", str(path(stateDoc, "host.architecture")));
        result.put("containerRuntime", str(path(stateDoc, "container.runtime")));
        result.put("cpu", cpuBlock(cpuUsage, (Double) req.get("cpuRequestCores"), (Double) req.get("cpuLimitCores"),
                (String) req.get("cpuLimitCoverage"), cpuAllocatable));
        result.put("memory", memoryBlock(memWorkingSet, memUsage, memRss, (Double) req.get("memoryRequestBytes"),
                (Double) req.get("memoryLimitBytes"), (String) req.get("memoryLimitCoverage"), memoryAllocatable));

        Double fsUsed = number(path(nodeDoc, "kubernetes.node.fs.used.bytes"));
        Double fsCapacity = number(path(nodeDoc, "kubernetes.node.fs.capacity.bytes"));
        Map<String, Object> disk = new LinkedHashMap<>();
        disk.put("usedBytes", fsUsed);
        disk.put("capacityBytes", fsCapacity);
        disk.put("availableBytes", number(path(nodeDoc, "kubernetes.node.fs.available.bytes")));
        disk.put("usedPct", percent(fsUsed, fsCapacity));
        result.put("filesystem", disk);

        long running = pods.stream().filter(p -> "Running".equals(p.get("status"))).count();
        Double podCapacity = number(state.get("podsAllocatable"));
        result.put("pods", Map.of("running", running, "total", pods.size(),
                "allocatable", podCapacity == null ? 0 : podCapacity.longValue()));
        result.put("restarts", restarts(scope, st, et, null, null, containers));
        result.put("conditions", nodeTableService.getConditions(scope, st, et));
        result.put("events", null);   // not collected
        return result;
    }

    /* ============================================== workload =============================================== */

    public Map<String, Object> getWorkloadDetails(Scope scope, String st, String et, String namespace, String kind,
                                                  String name) throws IOException {
        List<String> namespaces = List.of(namespace);
        String wanted = kind + "/" + name;

        Map<String, Object> workload = workloadStateService.getWorkloads(scope, st, et, namespaces).stream()
                .filter(w -> kind.equalsIgnoreCase(String.valueOf(w.get("kind"))) && name.equals(w.get("name")))
                .findFirst().orElse(Map.of());

        Map<String, String> owners = workloadStateService.podOwners(scope, st, et, namespaces);
        List<Map<String, Object>> allPods = podTableService.getPods(scope, st, et, namespaces, null);
        List<Map<String, Object>> pods = new ArrayList<>();
        for (Map<String, Object> p : allPods) {
            if (wanted.equalsIgnoreCase(owners.get(id(p, "namespace", "name")))) pods.add(p);
        }
        boolean guessed = false;
        if (pods.isEmpty() && "DaemonSet".equalsIgnoreCase(kind)) {   // no owner field in the data: match "<name>-<5 chars>"
            Pattern pattern = Pattern.compile("^" + Pattern.quote(name) + "-[a-z0-9]{5}$");
            for (Map<String, Object> p : allPods) {
                if (pattern.matcher(String.valueOf(p.get("name"))).matches()) pods.add(p);
            }
            guessed = !pods.isEmpty();
        }
        List<String> podNames = pods.stream().map(p -> String.valueOf(p.get("name"))).toList();
        List<Map<String, Object>> containers = podNames.isEmpty() ? List.of()
                : containerTableService.getContainers(scope, st, et, namespaces, podNames);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", name);
        result.put("kind", workload.getOrDefault("kind", kind));
        result.put("namespace", namespace);
        result.put("status", workload.get("status"));
        result.put("statusReason", workload.get("statusReason"));
        result.put("replicas", Map.of("ready", workload.getOrDefault("ready", 0), "desired", workload.getOrDefault("desired", 0)));
        result.put("podsMatchedByName", guessed);
        result.put("pods", pods);
        if (!podNames.isEmpty()) {
            result.putAll(usageBlocks(scope, st, et, namespaces, podNames, containers, pods, null, null));
            result.put("restarts", restarts(scope, st, et, namespaces, podNames, containers));
        }
        result.put("age", null);      // creation time of the workload is not collected
        result.put("events", null);   // not collected
        return result;
    }

    /* ======================================== shared calculations ========================================== */

    /** cpu, memory and filesystem blocks for a group of pods (one pod, a workload or a namespace). */
    private Map<String, Object> usageBlocks(Scope scope, String st, String et, List<String> namespaces,
                                            List<String> pods, List<Map<String, Object>> containers,
                                            List<Map<String, Object>> podRows, Double cpuAllocatable,
                                            Double memoryAllocatable) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        List<Map<String, Object>> live = containers.stream()
                .filter(c -> !"Terminated".equals(c.get("state")) && !"init".equals(c.get("type"))).toList();
        Map<String, Object> req = resources(live);

        Double cpuUsage = sum(podRows, "cpuNanocores");
        Map<String, Map<String, FieldValue>> mem = latestPerEntity(client, index,
                tableQuery(scope, start, end, "kubernetes.pod", namespaces, pods), "kubernetes.pod.name", false,
                "kubernetes.pod.memory.usage.bytes", "kubernetes.pod.memory.working_set.bytes",
                "kubernetes.pod.memory.rss.bytes");
        Double usage = sumField(mem, "kubernetes.pod.memory.usage.bytes");
        Double workingSet = sumField(mem, "kubernetes.pod.memory.working_set.bytes");
        Double rss = sumField(mem, "kubernetes.pod.memory.rss.bytes");

        Map<String, Map<String, FieldValue>> rootfs = latestPerEntity(client, index,
                tableQuery(scope, start, end, "kubernetes.container", namespaces, pods), "container.id", false,
                "kubernetes.container.rootfs.used.bytes");
        Map<String, Object> fs = new LinkedHashMap<>();
        fs.put("usedBytes", sumField(rootfs, "kubernetes.container.rootfs.used.bytes"));

        Map<String, Object> blocks = new LinkedHashMap<>();
        blocks.put("cpu", cpuBlock(cpuUsage, (Double) req.get("cpuRequestCores"), (Double) req.get("cpuLimitCores"),
                (String) req.get("cpuLimitCoverage"), cpuAllocatable));
        blocks.put("memory", memoryBlock(workingSet, usage, rss, (Double) req.get("memoryRequestBytes"),
                (Double) req.get("memoryLimitBytes"), (String) req.get("memoryLimitCoverage"), memoryAllocatable));
        blocks.put("filesystem", fs);
        return blocks;
    }

    /** Sum of requests and limits over containers; coverage = containers that define the value. */
    private Map<String, Object> resources(List<Map<String, Object>> containers) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("cpuRequestCores", sum(containers, "cpuRequestCores"));
        r.put("cpuLimitCores", sum(containers, "cpuLimitCores"));
        r.put("cpuLimitCoverage", coverage(containers, "cpuLimitCores"));
        r.put("memoryRequestBytes", sum(containers, "memoryRequestBytes"));
        r.put("memoryLimitBytes", sum(containers, "memoryLimitBytes"));
        r.put("memoryLimitCoverage", coverage(containers, "memoryLimitBytes"));
        return r;
    }

    private String coverage(List<Map<String, Object>> containers, String key) {
        if (containers.isEmpty()) return null;
        long defined = containers.stream().filter(c -> number(c.get(key)) != null).count();
        return defined + "/" + containers.size();
    }

    private Map<String, Object> cpuBlock(Double usageNanocores, Double request, Double limit, String limitCoverage,
                                         Double allocatable) {
        Double usage = usageNanocores == null ? null : usageNanocores / 1e9;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("usageCores", round(usage));
        m.put("requestCores", round(request));
        m.put("limitCores", round(limit));
        m.put("limitCoverage", limitCoverage);
        m.put("allocatableCores", round(allocatable));
        m.put("usagePctOfRequest", percent(usage, request));
        m.put("usagePctOfLimit", percent(usage, limit));
        m.put("usagePctOfAllocatable", percent(usage, allocatable));
        m.put("requestPctOfAllocatable", percent(request, allocatable));
        m.put("limitPctOfAllocatable", percent(limit, allocatable));
        m.put("unusedRequestCores", usage == null || request == null ? null : round(Math.max(0.0, request - usage)));
        m.put("userCores", null);       // not collected
        m.put("systemCores", null);
        m.put("ioWaitCores", null);
        m.put("throttledPct", null);
        return m;
    }

    private Map<String, Object> memoryBlock(Double workingSet, Double usage, Double rss, Double request, Double limit,
                                            String limitCoverage, Double allocatable) {
        Double ceiling = limit != null ? limit : request;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("usageBytes", usage);
        m.put("workingSetBytes", workingSet);
        m.put("rssBytes", rss);
        m.put("cacheBytes", usage == null || rss == null ? null : Math.max(0.0, usage - rss));   // approximation
        m.put("buffersBytes", null);    // not collected
        m.put("requestBytes", request);
        m.put("limitBytes", limit);
        m.put("limitCoverage", limitCoverage);
        m.put("allocatableBytes", allocatable);
        m.put("freeBytes", workingSet == null || ceiling == null ? null : Math.max(0.0, ceiling - workingSet));
        m.put("usagePctOfRequest", percent(workingSet, request));
        m.put("usagePctOfLimit", percent(workingSet, limit));
        m.put("usagePctOfAllocatable", percent(workingSet, allocatable));
        m.put("requestPctOfAllocatable", percent(request, allocatable));
        m.put("limitPctOfAllocatable", percent(limit, allocatable));
        return m;
    }

    /** total restarts, containers whose last termination was OOMKilled, and the last terminations. */
    private Map<String, Object> restarts(Scope scope, String st, String et, List<String> namespaces,
                                         List<String> pods, List<Map<String, Object>> containers) throws IOException {
        List<Map<String, Object>> last = latestRows(client, index, scope, st, et, "kubernetes.state_container",
                namespaces, pods,
                keys("namespace", "kubernetes.namespace", "pod", "kubernetes.pod.name",
                        "name", "kubernetes.container.name"),
                Map.of("reason", "kubernetes.container.status.last_terminated_reason",
                        "exitCode", "kubernetes.container.status.last_terminated_exitcode",
                        "at", "kubernetes.container.status.last_terminated_timestamp"));
        List<Map<String, Object>> terminations = new ArrayList<>();
        long oom = 0;
        for (Map<String, Object> l : last) {
            if (l.get("reason") == null) continue;
            Double at = number(l.get("at"));
            Map<String, Object> t = new LinkedHashMap<>();
            t.put("pod", l.get("pod"));
            t.put("container", l.get("name"));
            t.put("reason", l.get("reason"));
            t.put("exitCode", l.get("exitCode"));
            t.put("at", at == null ? null : Instant.ofEpochSecond(at.longValue()).toString());
            terminations.add(t);
            if ("OOMKilled".equals(l.get("reason"))) oom++;
        }
        Double total = sum(containers, "restarts");
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("total", total == null ? 0L : total.longValue());
        m.put("oomKilledContainers", oom);
        m.put("lastTerminations", terminations);
        return m;
    }

    /** Guaranteed: every container has cpu and memory request = limit. BestEffort: nothing set. Otherwise Burstable. */
    private String qosClass(List<Map<String, Object>> containers) {
        List<Map<String, Object>> own = containers.stream().filter(c -> !"init".equals(c.get("type"))).toList();
        if (own.isEmpty()) return null;
        boolean anySet = false;
        boolean guaranteed = true;
        for (Map<String, Object> c : own) {
            Double cr = number(c.get("cpuRequestCores")), cl = number(c.get("cpuLimitCores"));
            Double mr = number(c.get("memoryRequestBytes")), ml = number(c.get("memoryLimitBytes"));
            if (cr != null || cl != null || mr != null || ml != null) anySet = true;
            if (cl == null || ml == null || (cr != null && !cr.equals(cl)) || (mr != null && !mr.equals(ml))) guaranteed = false;
        }
        return !anySet ? "BestEffort" : guaranteed ? "Guaranteed" : "Burstable";
    }

    /* ----------------------------------------------- small helpers ----------------------------------------- */

    /** Newest document of a dataset in the last minutes before et (never after now); whole range if that is empty. */
    private Map<String, Object> currentDoc(Scope scope, String st, String et, String dataset, List<String> namespaces,
                                           List<String> pods) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Instant now = Instant.now();
        Instant from = (end.isAfter(now) ? now : end).minus(CURRENT);
        if (from.isBefore(start)) from = start;
        Query narrow = tableQuery(scope, from, end, dataset, namespaces, pods);
        Map<String, Object> doc = latestDoc(client, index, narrow);
        return !doc.isEmpty() ? doc : latestDoc(client, index, tableQuery(scope, start, end, dataset, namespaces, pods));
    }

    private Double sumField(Map<String, Map<String, FieldValue>> rows, String field) {
        Double total = null;
        for (Map<String, FieldValue> r : rows.values()) {
            Double v = asDouble(r.get(field));
            if (v != null) total = (total == null ? 0.0 : total) + v;
        }
        return total;
    }

    private Map<String, Object> owner(String owner) {
        if (owner == null || !owner.contains("/")) return null;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", owner.substring(0, owner.indexOf('/')));
        m.put("name", owner.substring(owner.indexOf('/') + 1));
        return m;
    }

    private Long ageSeconds(Object iso) {
        if (iso == null) return null;
        try {
            return Duration.between(Instant.parse(String.valueOf(iso)), Instant.now()).getSeconds();
        } catch (RuntimeException e) {
            return null;
        }
    }
}

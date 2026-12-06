package com.apmosys.kubernetes.service.table;



import com.apmosys.kubernetes.util.Scope;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

import static com.apmosys.kubernetes.util.TableHelper.*;

@Service
@RequiredArgsConstructor
public class PodTableService {

    private final ElasticsearchClient client;
    private final ContainerTableService containerTableService;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public List<Map<String, Object>> getPods(Scope scope, String st, String et,
                                             List<String> namespaces, List<String> pods) throws IOException {

        LinkedHashMap<String, String> keys = keys(
                "namespace", "kubernetes.namespace",
                "name", "kubernetes.pod.name");

        List<Map<String, Object>> rows = latestRows(client, index, scope, st, et,
                "kubernetes.state_pod", namespaces, pods, keys,
                Map.of("status", "kubernetes.pod.status.phase",
                        "ip", "kubernetes.pod.ip",
                        "node", "kubernetes.node.name",
                        "replicaSet", "kubernetes.replicaset.name"));

        Map<String, Map<String, Object>> usage = indexBy(latestRows(client, index, scope, st, et,
                        "kubernetes.pod", namespaces, pods, keys,
                        Map.of("cpuNanocores", "kubernetes.pod.cpu.usage.nanocores",
                                "memoryBytes", "kubernetes.pod.memory.working_set.bytes",
                                "startTime", "kubernetes.pod.start_time")),
                "namespace", "name");

        // ready count and restarts come from the pod's containers
        Map<String, List<Map<String, Object>>> containers = new HashMap<>();
        for (Map<String, Object> c : containerTableService.getContainers(scope, st, et, namespaces, pods)) {
            if (!"init".equals(c.get("type"))) {
                containers.computeIfAbsent(id(c, "namespace", "pod"), k -> new ArrayList<>()).add(c);
            }
        }

        for (Map<String, Object> pod : rows) {
            Map<String, Object> u = usage.getOrDefault(id(pod, "namespace", "name"), Map.of());
            List<Map<String, Object>> own = containers.getOrDefault(id(pod, "namespace", "name"), List.of());
            Double nanocores = number(u.get("cpuNanocores"));
            Double restarts = sum(own, "restarts");
            long ready = own.stream().filter(c -> isTrue(c.get("isReady"))).count();

            pod.put("status", capitalize(pod.get("status")));
            pod.put("ready", own.isEmpty() ? null : ready + "/" + own.size());
            pod.put("restarts", restarts == null ? null : restarts.longValue());
            pod.put("cpuMillicores", nanocores == null ? null : round(nanocores / 1_000_000));
            pod.put("memoryBytes", u.get("memoryBytes"));
            pod.put("startTime", u.get("startTime"));
            pod.put("age", age(u.get("startTime"), et));
        }
        return rows;
    }

    /** Volumes of the selected pod(s). Only name and size are collected. */
    public List<Map<String, Object>> getPodVolumes(Scope scope, String st, String et,
                                                   List<String> namespaces, List<String> pods) throws IOException {
        List<Map<String, Object>> rows = latestRows(client, index, scope, st, et,
                "kubernetes.volume", namespaces, pods,
                keys("namespace", "kubernetes.namespace",
                        "pod", "kubernetes.pod.name",
                        "name", "kubernetes.volume.name"),
                Map.of("usedBytes", "kubernetes.volume.fs.used.bytes",
                        "capacityBytes", "kubernetes.volume.fs.capacity.bytes"));
        rows.forEach(r -> {
            r.put("path", null);
            r.put("type", null);
            r.put("source", null);
            r.put("readOnly", null);
        });
        return rows;
    }
}

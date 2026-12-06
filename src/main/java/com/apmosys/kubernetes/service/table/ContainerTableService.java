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
public class ContainerTableService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    /** One row per container: state from kube-state-metrics + usage from kubelet. */
    public List<Map<String, Object>> getContainers(Scope scope, String st, String et,
                                                   List<String> namespaces, List<String> pods) throws IOException {

        LinkedHashMap<String, String> keys = keys(
                "namespace", "kubernetes.namespace",
                "pod", "kubernetes.pod.name",
                "name", "kubernetes.container.name");

        List<Map<String, Object>> containers = latestRows(client, index, scope, st, et,
                "kubernetes.state_container", namespaces, pods, keys,
                Map.of("image", "container.image.name",
                        "type", "kubernetes.container.type",
                        "state", "kubernetes.container.status.phase",
                        "reason", "kubernetes.container.status.reason",
                        "isReady", "kubernetes.container.status.ready",
                        "restarts", "kubernetes.container.status.restarts",
                        "cpuRequestCores", "kubernetes.container.cpu.request.cores",
                        "cpuLimitCores", "kubernetes.container.cpu.limit.cores",
                        "memoryRequestBytes", "kubernetes.container.memory.request.bytes",
                        "memoryLimitBytes", "kubernetes.container.memory.limit.bytes"));

        Map<String, Map<String, Object>> usage = indexBy(latestRows(client, index, scope, st, et,
                        "kubernetes.container", namespaces, pods, keys,
                        Map.of("cpuNanocores", "kubernetes.container.cpu.usage.nanocores",
                                "memoryBytes", "kubernetes.container.memory.workingset.bytes")),
                "namespace", "pod", "name");

        for (Map<String, Object> c : containers) {
            Map<String, Object> u = usage.getOrDefault(id(c, "namespace", "pod", "name"), Map.of());
            Double nanocores = number(u.get("cpuNanocores"));

            c.put("state", capitalize(c.get("state")));
            c.put("ready", isTrue(c.get("isReady")) ? "1/1" : "0/1");
            c.put("cpuMillicores", nanocores == null ? null : round(nanocores / 1_000_000));
            c.put("memoryBytes", u.get("memoryBytes"));
        }
        return containers;
    }
}
package com.apmosys.kubernetes.service;

import com.apmosys.kubernetes.util.Scope;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

/**
 * Cluster -> nodes comes from MySQL, not from Elasticsearch:
 * application_master (application_type = 'AKS') joined to NodeMetadata (nodename, hostname) by app_id.
 * Cached for a minute.
 */
@Service
@RequiredArgsConstructor
public class ClusterResolver {

    private static final long TTL_MS = 60_000;
    private static final String SQL =
            "SELECT a.application_name, n.nodename, n.hostname "
                    + "FROM application_master a JOIN NodeMetadata n ON n.app_id = a.app_id "
                    + "WHERE a.application_type = 'AKS' AND a.is_active = 'Y' "
                    + "ORDER BY a.application_name, n.nodename";

    private record NodeRef(String nodeName, String hostName) {
    }

    private final JdbcTemplate jdbc;

    private volatile Map<String, List<NodeRef>> cache = Map.of();
    private volatile long loadedAt = 0;

    /** Scope of a cluster page: host.name is one of the cluster's host names. */
    public Scope cluster(String cluster) {
        List<NodeRef> nodes = load().get(cluster);
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalArgumentException("Unknown cluster or cluster without nodes: " + cluster);
        }
        return new Scope(nodes.stream().map(NodeRef::hostName).filter(Objects::nonNull).distinct().toList(), null);
    }

    /** Scope of a node page: kubernetes.node.name, plus the node's host names for documents without a node field. */
    public Scope node(String node) {
        List<String> hosts = load().values().stream().flatMap(List::stream)
                .filter(n -> node.equals(n.nodeName()) && n.hostName() != null)
                .map(NodeRef::hostName).distinct().toList();
        return new Scope(hosts.isEmpty() ? null : hosts, node);
    }

    /** Cluster scope of the cluster a node belongs to (for data a cluster collects once, such as events). */
    public Scope clusterOfNode(String node) {
        for (Map.Entry<String, List<NodeRef>> cluster : load().entrySet()) {
            if (cluster.getValue().stream().anyMatch(n -> node.equals(n.nodeName()))) {
                return cluster(cluster.getKey());
            }
        }
        throw new IllegalArgumentException("Unknown node: " + node);
    }

    /** For the cluster dropdown: cluster name -> [{nodeName, hostName}]. Clusters without nodes are left out. */
    public Map<String, List<Map<String, Object>>> structure() {
        Map<String, List<Map<String, Object>>> result = new LinkedHashMap<>();
        load().forEach((cluster, nodes) -> {
            List<Map<String, Object>> list = new ArrayList<>();
            for (NodeRef n : nodes) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("nodeName", n.nodeName());
                row.put("hostName", n.hostName());
                list.add(row);
            }
            result.put(cluster, list);
        });
        return result;
    }

    private Map<String, List<NodeRef>> load() {
        if (!cache.isEmpty() && System.currentTimeMillis() - loadedAt < TTL_MS) {
            return cache;
        }
        synchronized (this) {
            if (cache.isEmpty() || System.currentTimeMillis() - loadedAt >= TTL_MS) {
                Map<String, List<NodeRef>> loaded = new LinkedHashMap<>();
                jdbc.query(SQL, rs -> {
                    loaded.computeIfAbsent(rs.getString("application_name"), k -> new ArrayList<>())
                            .add(new NodeRef(rs.getString("nodename"), rs.getString("hostname")));
                });
                cache = loaded;
                loadedAt = System.currentTimeMillis();
            }
            return cache;
        }
    }
}

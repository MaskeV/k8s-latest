package com.apmosys.kubernetes.util;

import java.util.List;

/**
 * Which part of the data a request is about. Metricbeat documents carry no cluster field, so a cluster is
 * the set of host names that MySQL (application_master + NodeMetadata) lists for it.
 *
 * hosts: host.name values (cluster scope: all hosts of the cluster; node scope: the host names of that node).
 * node:  kubernetes.node.name for node pages, null for cluster pages.
 */
public record Scope(List<String> hosts, String node) {

    /** Only the node name (used for per-node lookups inside a cluster request). */
    public static Scope ofNode(String node) {
        return new Scope(null, node);
    }
}

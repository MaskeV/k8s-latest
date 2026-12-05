package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.*;
import com.apmosys.kubernetes.service.table.ContainerTableService;
import com.apmosys.kubernetes.service.table.LogTableService;
import com.apmosys.kubernetes.service.table.NamespaceTableService;
import com.apmosys.kubernetes.service.table.NodeTableService;
import com.apmosys.kubernetes.service.table.PodTableService;
import com.apmosys.kubernetes.service.table.PvcTableService;
import com.apmosys.kubernetes.service.table.ServiceTableService;
import com.apmosys.kubernetes.service.table.WorkloadTableService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

import static com.apmosys.kubernetes.util.RequestParams.one;

/**
 * Table APIs. All GET. hostName = node name, st / et = time range.
 * Every page is scoped by one parent, so namespace / pod are single values.
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/table")
@RequiredArgsConstructor
public class K8sTableController {

    private final PvcTableService pvcTableService;
    private final ContainerTableService containerTableService;
    private final PodTableService podTableService;
    private final NodeTableService nodeTableService;
    private final NamespaceTableService namespaceTableService;
    private final ServiceTableService serviceTableService;
    private final LogTableService logTableService;
    private final WorkloadTableService workloadTableService;
    private final ServiceDetailService serviceDetailService;

    /** Namespace details > PVC tab. */
    @GetMapping("/pvcs")
    public ResponseEntity<ServiceResponse> pvcs(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace) throws IOException {
        return ok(pvcTableService.getPvcs(hostName, st, et, one(namespace)));
    }

    /** Pod details > Containers tab. */
    @GetMapping("/containers")
    public ResponseEntity<ServiceResponse> containers(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(containerTableService.getContainers(hostName, st, et, one(namespace), one(pod)));
    }

    /** Node details > Pods. namespace is an optional filter. */
    @GetMapping("/pods")
    public ResponseEntity<ServiceResponse> pods(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(podTableService.getPods(hostName, st, et, one(namespace), null));
    }

    /** Pod details > Volume mounts. */
    @GetMapping("/podVolumes")
    public ResponseEntity<ServiceResponse> podVolumes(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String pod) throws IOException {
        return ok(podTableService.getPodVolumes(hostName, st, et, one(namespace), one(pod)));
    }

    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(nodeTableService.getNodes(hostName, st, et));
    }

    /** Node details > Conditions (hostName = the node). */
    @GetMapping("/nodeConditions")
    public ResponseEntity<ServiceResponse> nodeConditions(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(nodeTableService.getConditions(hostName, st, et));
    }

    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et) throws IOException {
        return ok(namespaceTableService.getNamespaces(hostName, st, et, null));
    }

    /** namespace is an optional filter (namespace details uses it). */
    @GetMapping("/services")
    public ResponseEntity<ServiceResponse> services(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(serviceTableService.getServices(hostName, st, et, one(namespace)));
    }

    /** Logs tab of a pod (namespace + pod) or of a namespace (namespace only). */
    @GetMapping("/logs")
    public ResponseEntity<ServiceResponse> logs(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace,
            @RequestParam(required = false) String pod, @RequestParam(required = false) Integer size)
            throws IOException {
        return ok(logTableService.getLogs(hostName, st, et, one(namespace), one(pod), size));
    }

    /** Workloads page (no namespace) or namespace details > Workloads (namespace). */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam(required = false) String namespace) throws IOException {
        return ok(workloadTableService.getWorkloads(hostName, st, et, one(namespace)));
    }

    /** Workload details > Pods. kind: Deployment (default), DaemonSet, ReplicaSet. */
    @GetMapping("/workloadPods")
    public ResponseEntity<ServiceResponse> workloadPods(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String name,
            @RequestParam(required = false) String kind) throws IOException {
        return ok(workloadTableService.getWorkloadPods(hostName, st, et, namespace, name, kind));
    }

    /** Service details page. */
    @GetMapping("/serviceDetails")
    public ResponseEntity<ServiceResponse> serviceDetails(@RequestParam String hostName, @RequestParam String st,
            @RequestParam String et, @RequestParam String namespace, @RequestParam String service)
            throws IOException {
        return ok(serviceDetailService.getServiceDetails(hostName, st, et, namespace, service));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}

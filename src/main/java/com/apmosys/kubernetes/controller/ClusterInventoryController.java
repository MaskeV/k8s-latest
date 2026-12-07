package com.apmosys.kubernetes.controller;



import com.apmosys.kubernetes.service.ClusterInventoryService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

/**
 * APIs for the new Kubernetes feature (frontend: features/Infrastructure/kubernetes).
 */
@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/inventory")
public class ClusterInventoryController {

    private final ClusterInventoryService clusterInventoryService;

    /**
     * Cluster list page: one row per cluster plus the summary cards.
     *
     * @param st optional, yyyyMMddHHmm. Start of the discovery window (default et minus 24h).
     * @param et optional, yyyyMMddHHmm. End of the discovery window (default now).
     */
    @GetMapping("/clusters")
    public ResponseEntity<ServiceResponse> getClusters(@RequestParam(required = false) String st,
                                                       @RequestParam(required = false) String et) throws IOException {
        return ServiceResponse.wrapResponse(clusterInventoryService.getClusters(st, et));
    }
}
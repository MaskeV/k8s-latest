package com.apmosys.kubernetes.controller;



import com.apmosys.kubernetes.service.NodeMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.io.IOException;

@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/node")
public class NodeMetricsController {

    @Autowired
    private NodeMetricsService nodeMetricsService;

   @GetMapping("/cpu")
    public ResponseEntity<ServiceResponse> getCpuUsage(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
         return ResponseEntity.ok(nodeMetricsService.getCpuUsage(hostName, st, et, resolution));
   }

   @GetMapping("podsAllocatedAllocatable")
    public ResponseEntity<ServiceResponse> getPodSummary(@RequestParam String hostName, @RequestParam String st, @RequestParam String et) throws IOException {
       return ResponseEntity.ok(nodeMetricsService.getPodSummary(hostName,st,et));
   }

   @GetMapping("/network/rx")
    public ResponseEntity<ServiceResponse> getNodeNetworkRx(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
       return ResponseEntity.ok(nodeMetricsService.getNodeNetworkRx(hostName, st, et, resolution));
   }

   @GetMapping("/network/tx")
   public ResponseEntity<ServiceResponse> getNodeNetworkTx(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
       return ResponseEntity.ok(nodeMetricsService.getNodeNetworkTx(hostName, st, et, resolution));
   }

   @GetMapping("/memory")
   public ResponseEntity<ServiceResponse> getNodeMemoryMetrics(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
       return ResponseEntity.ok(nodeMetricsService.getNodeMemoryMetrics(hostName, st, et, resolution));
   }

    @GetMapping("/memory/workingset")
    public ResponseEntity<ServiceResponse> getNodeMemoryWorkingSetMetrics(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(nodeMetricsService.getNodeMemoryWorkingSetMetrics(hostName, st, et, resolution));
    }

    @GetMapping("/filesystem")
    public ResponseEntity<ServiceResponse> getNodeFilesystemMetrics(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(nodeMetricsService.getNodeFilesystemMetrics(hostName, st, et, resolution));
    }

    @GetMapping("/filesystem/inodes")
    public ResponseEntity<ServiceResponse> getNodeFilesystemInodeMetrics(@RequestParam String hostName, @RequestParam String st, @RequestParam String et, @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(nodeMetricsService.getNodeFilesystemInodeMetrics(hostName, st, et, resolution));
    }

    @GetMapping("/metadataNode")
    public ResponseEntity<ServiceResponse> getNodeMetadata(@RequestParam String hostName, @RequestParam String st, @RequestParam String et) throws IOException {
        return ResponseEntity.ok(nodeMetricsService.getNodeMetadata(hostName, st, et));
    }


}

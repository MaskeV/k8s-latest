package com.apmosys.kubernetes.service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;

import co.elastic.clients.elasticsearch.core.SearchRequest;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ResolutionInfo;
import com.apmosys.kubernetes.util.ServiceResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;


import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.AvgAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.CardinalityAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FilterAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.MaxAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.aggregations.TopMetricsAggregate;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import lombok.RequiredArgsConstructor;

import static com.apmosys.kubernetes.util.EsQueryService.*;

@Service
@RequiredArgsConstructor
public class NodeMetricsService {

    private static final double GIB = 1024d * 1024d * 1024d;

    private final ElasticsearchClient client;

    public static final String timezone = "Asia/Kolkata";

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public ServiceResponse serviceResponse(Object data){
        ServiceResponse serviceResponse = new ServiceResponse();
        serviceResponse.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        serviceResponse.setServiceResponse(data);
        return serviceResponse;
    }

    public ServiceResponse getCpuUsage(String hostName, String startTime, String endTime, String resolution) throws IOException {
          return serviceResponse(fetchCpuUsage(hostName, startTime, endTime, resolution, "kubernetes.node.cpu.usage.nanocores", "kubernetes.node.cpu.allocatable.cores"));
    }

    public ServiceResponse getNodeNetworkRx(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchNetworkRx(hostName, st, et, resolution));
    }

    public ServiceResponse getNodeNetworkTx(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchNetworkTx(hostName, st, et, resolution));
    }

    public ServiceResponse getNodeMemoryMetrics(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchMemoryMetrics(hostName, st, et, resolution));
    }

    public ServiceResponse getNodeMemoryWorkingSetMetrics(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchMemoryWorkingSetMetrics(hostName, st, et, resolution));
    }

    public ServiceResponse getPodSummary(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchPodsSummary(hostName, st, et));
    }

    public ServiceResponse getNodeFilesystemMetrics(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchNodeFilesystemMetrics(hostName, st, et, resolution));
    }

    public ServiceResponse getNodeFilesystemInodeMetrics(String hostName, String st, String et, String resolution) throws IOException {
        return serviceResponse(fetchNodeFilesystemInodeMetrics(hostName, st, et, resolution));
    }


    public ServiceResponse getNodeMetadata(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchNodeMetadata(hostName, st, et));
    }

    private Map<String, Map<String, Object>> fetchNodeMetadata(String hostName, String st, String et) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        String interval = CommonUtils.getInterval(duration);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("arch", topMetric("kubernetes.labels.kubernetes_io/arch"));
        metrics.put("os", topMetric("kubernetes.labels.kubernetes_io/arch"));
        metrics.put("hostname", topMetric("kubernetes.labels.kubernetes_io/hostname"));
        metrics.put("ready", topMetric("kubernetes.node.status.ready"));
        metrics.put("unschedulable", topMetric("kubernetes.node.status.unschedulable"));
        metrics.put("disk_pressure", topMetric("kubernetes.node.status.disk_pressure"));
        metrics.put("memory_pressure", topMetric("kubernetes.node.status.memory_pressure"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node", "kubernetes.state_node"))
                .aggregations("node", termsByKey("kubernetes.node.name",10000, metrics)));
        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);
        return processNodeMetadata(searchResponse);
    }

    public Map<String,Map<String, Object>> processNodeMetadata(SearchResponse<Void> searchResponse){

        Map<String, Map<String,Object>> result = new HashMap<>();

        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("node").sterms();

        for(StringTermsBucket  bucket: stringTermsAggregate.buckets().array()){

            Map<String, Object> node = new HashMap<>();

            node.put("arch", extractMetric(bucket, "arch"));
            node.put("os", extractMetric(bucket, "os"));
            node.put("hostname", extractMetric(bucket, "hostname"));
            node.put("ready", extractMetric(bucket, "ready"));
            node.put("unschedulable", extractMetric(bucket, "unschedulable"));
            node.put("disk_pressure", extractMetric(bucket, "disk_pressure"));
            node.put("memory_pressure", extractMetric(bucket, "memory_pressure"));

            result.put(bucket.key().stringValue(),node);
        }
        return result;

    }



    private Map<String, List<Map<String, Object>>> fetchNetworkRx(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", max("kubernetes.node.network.rx.bytes"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node"))
                .aggregations("0", termsByKey("kubernetes.node.name",10000, dateHistrogramMap)));

         SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

         return processNetworkRx(searchResponse,interval);


    }

    public Map<String, List<Map<String,Object>>> processNetworkRx(SearchResponse<Void> searchResponse, String interval){

        Map<String, List<Map<String,Object>>> result = new HashMap<>();

        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("0").sterms();
        for(StringTermsBucket  bucket: stringTermsAggregate.buckets().array()){
            DateHistogramAggregate histogramAggregate = bucket.aggregations().get("1").dateHistogram();
            for(DateHistogramBucket timeBucket: histogramAggregate.buckets().array()){
                long epochMillis = timeBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                MaxAggregate maxAggregate = timeBucket.aggregations().get("2").max();
                double network_rx_bytes = finite(maxAggregate.value());
                double network_rx_kbps = network_rx_bytes/1024d;
                Map<String,Object> datapoints = new HashMap<>();
                datapoints.put("time_bucket",timeBucketKey);
                datapoints.put("network_rx_bytes",network_rx_bytes);
                datapoints.put("network_rx_kbps", network_rx_kbps);
                result.computeIfAbsent(bucket.key().stringValue(),k-> new ArrayList<>()).add(datapoints);
            }
        }
        return result;

    }

    private Map<String, List<Map<String, Object>>> fetchNetworkTx(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", max("kubernetes.node.network.tx.bytes"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node"))
                .aggregations("0", termsByKey("kubernetes.node.name",1000000, dateHistrogramMap)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processNetworkTx(searchResponse,interval);


    }

    public Map<String, List<Map<String,Object>>> processNetworkTx(SearchResponse<Void> searchResponse, String interval){

        Map<String, List<Map<String,Object>>> result = new HashMap<>();

        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("0").sterms();
        for(StringTermsBucket  bucket: stringTermsAggregate.buckets().array()){
            DateHistogramAggregate histogramAggregate = bucket.aggregations().get("1").dateHistogram();
            for(DateHistogramBucket timeBucket: histogramAggregate.buckets().array()){
                long epochMillis = timeBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                MaxAggregate maxAggregate = timeBucket.aggregations().get("2").max();
                double network_tx_bytes = finite(maxAggregate.value());
                double network_tx_kbps = network_tx_bytes/1024d;
                Map<String,Object> datapoints = new HashMap<>();
                datapoints.put("time_bucket",timeBucketKey);
                datapoints.put("network_tx_bytes",network_tx_bytes);
                datapoints.put("network_tx_kbps", network_tx_kbps);
                result.computeIfAbsent(bucket.key().stringValue(),k-> new ArrayList<>()).add(datapoints);
            }
        }
        return result;

    }

    private Map<String, List<Map<String, Object>>> fetchMemoryMetrics(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", avg("kubernetes.node.memory.usage.bytes"));
        metrics.put("3", max("kubernetes.node.memory.capacity.bytes"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node","kubernetes.state_node"))
                .aggregations("0", termsByKey("kubernetes.node.name",10, dateHistrogramMap)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processMemoryUsage(searchResponse,interval);

    }
    public Map<String, List<Map<String,Object>>> processMemoryUsage(SearchResponse<Void> response,  String interval){
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();
        for(StringTermsBucket nodeBucket: nodeTerms.buckets().array()){

            String nodeName = nodeBucket.key().stringValue();
            DateHistogramAggregate dateHistogramAggregate = nodeBucket.aggregations().get("1").dateHistogram();

            for(DateHistogramBucket dateHistogramBucket: dateHistogramAggregate.buckets().array()) {

                long epochMillis = dateHistogramBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                AvgAggregate usageAvg = dateHistogramBucket.aggregations().get("2").avg();
                MaxAggregate capacityMax = dateHistogramBucket.aggregations().get("3").max();

                double usage = finite(usageAvg.value());
                double usageGb = usage/GIB;
                double capacity = finite(capacityMax.value());
                double capacityGb = capacity/GIB;
                double pct = capacity > 0 ? (usage*100.0)/capacity : 0.0;

                if(Double.isNaN(usage) || Double.isInfinite(usage)){
                    usage=0.0;
                }


                Map<String,Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket",timeBucketKey);
                dataPoint.put("memory_usage_gb",usageGb);
                dataPoint.put("memory_capacity_gb",capacityGb);
                dataPoint.put("memory_usage_pct",round2(pct));
                result.computeIfAbsent(nodeName,k->new ArrayList<>()).add(dataPoint);
            }
        }
        return result;
    }

    private Map<String, List<Map<String, Object>>> fetchNodeFilesystemMetrics(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", avg("kubernetes.node.fs.used.bytes"));
        metrics.put("3", max("kubernetes.node.fs.capacity.bytes"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node"))
                .aggregations("0", termsByKey("kubernetes.node.name",10000, dateHistrogramMap)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processNodeFileSystem(searchResponse,interval);

    }

    public Map<String, List<Map<String,Object>>> processNodeFileSystem(SearchResponse<Void> response, String interval){
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();
        for(StringTermsBucket nodeBucket: nodeTerms.buckets().array()){

            String nodeName = nodeBucket.key().stringValue();
            DateHistogramAggregate dateHistogramAggregate = nodeBucket.aggregations().get("1").dateHistogram();

            for(DateHistogramBucket dateHistogramBucket: dateHistogramAggregate.buckets().array()) {

                long epochMillis = dateHistogramBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                AvgAggregate fsUsageAvg = dateHistogramBucket.aggregations().get("2").avg();
                MaxAggregate capacityMax = dateHistogramBucket.aggregations().get("3").max();

                double fsUsage = finite(fsUsageAvg.value());
                double fsUsageGb =fsUsage/GIB;
                double fsCapacity = finite(capacityMax.value());
                double fsCapacityGb = fsCapacity/GIB;
                double pct = fsCapacity > 0 ? (fsUsage*100.0)/fsCapacity : 0.0;

                Map<String,Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket",timeBucketKey);
                dataPoint.put("filesystem_used_gb",fsUsageGb);
                dataPoint.put("filesystem_capacity_gb",fsCapacityGb);
                dataPoint.put("filesystem_usage_pct",round2(pct));
                result.computeIfAbsent(nodeName,k->new ArrayList<>()).add(dataPoint);
            }
        }
        return result;
    }


    private Map<String, List<Map<String, Object>>> fetchNodeFilesystemInodeMetrics(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", avg("kubernetes.node.fs.inodes.used"));
        metrics.put("3", max("kubernetes.node.fs.inodes.count"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node"))
                .aggregations("0", termsByKey("kubernetes.node.name",10000, dateHistrogramMap)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processFileSystemInodeMetrics(searchResponse,interval);

    }

    public Map<String, List<Map<String,Object>>> processFileSystemInodeMetrics(SearchResponse<Void> response, String interval){
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();
        for(StringTermsBucket nodeBucket: nodeTerms.buckets().array()){

            String nodeName = nodeBucket.key().stringValue();
            DateHistogramAggregate dateHistogramAggregate = nodeBucket.aggregations().get("1").dateHistogram();

            for(DateHistogramBucket dateHistogramBucket: dateHistogramAggregate.buckets().array()) {

                long epochMillis = dateHistogramBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                AvgAggregate inodeUsageAvg = dateHistogramBucket.aggregations().get("2").avg();
                MaxAggregate inodecapacityMax = dateHistogramBucket.aggregations().get("3").max();

                double inodeUsage = finite(inodeUsageAvg.value());
                double inodeCapacity = finite(inodecapacityMax.value());
                double pct = inodeCapacity > 0 ? (inodeUsage*100.0)/inodeCapacity : 0.0;

                Map<String,Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket",timeBucketKey);
                dataPoint.put("inodes_total",inodeCapacity);
                dataPoint.put("inodes_used",inodeUsage);
                dataPoint.put("inode_usage_pct",round2(pct));
                result.computeIfAbsent(nodeName,k->new ArrayList<>()).add(dataPoint);
            }
        }
        return result;
    }


    public Map<String, List<Map<String,Object>>> processMemoryWorkingSetMetrics(SearchResponse<Void> response, String interval){
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();
        for(StringTermsBucket nodeBucket: nodeTerms.buckets().array()){

            String nodeName = nodeBucket.key().stringValue();
            DateHistogramAggregate dateHistogramAggregate = nodeBucket.aggregations().get("1").dateHistogram();

            for(DateHistogramBucket dateHistogramBucket: dateHistogramAggregate.buckets().array()) {

                long epochMillis = dateHistogramBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                AvgAggregate workingSetusageAvg = dateHistogramBucket.aggregations().get("2").avg();
                MaxAggregate allocatableMax = dateHistogramBucket.aggregations().get("3").max();

                double workingSetUsage = finite(workingSetusageAvg.value());
                double workingSetUsageGb = workingSetUsage/GIB;
                double allocatable = finite(allocatableMax.value());
                double allocatableGb = allocatable/GIB;
                double pct = allocatable > 0 ? (workingSetUsage*100.0)/allocatable : 0.0;

                Map<String,Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket",timeBucketKey);
                dataPoint.put("memory_workingset_gb",workingSetUsageGb);
                dataPoint.put("memory_allocatable_gb",allocatableGb);
                dataPoint.put("memory_workingset_pct",round2(pct));
                result.computeIfAbsent(nodeName,k->new ArrayList<>()).add(dataPoint);
            }
        }
        return result;
    }

    private Map<String, List<Map<String, Object>>> fetchMemoryWorkingSetMetrics(String hostName, String st, String et, String resolution) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("2", avg("kubernetes.node.memory.workingset.bytes"));
        metrics.put("3", max("kubernetes.node.memory.allocatable.bytes"));

        Map<String, Aggregation> dateHistrogramMap = new HashMap<>();
        dateHistrogramMap.put("1", dateHistrogram(interval, start, end, metrics));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start, end, "kubernetes.node","kubernetes.state_node"))
                .aggregations("0", termsByKey("kubernetes.node.name",10000, dateHistrogramMap)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processMemoryWorkingSetMetrics(searchResponse,interval);

    }





    public Map<String, List<Map<String,Object>>> fetchCpuUsage(String hostName, String startTime, String endTime, String resolution, String usageField, String allocatableField) throws IOException {
          Instant start = CommonUtils.parseInstant(startTime);
          Instant end = CommonUtils.parseInstant(endTime);
          Duration duration = Duration.between(start, end);
          ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
          String interval = resolutionInfo.getFixedInterval();

          Map<String, Aggregation> metrics = new HashMap<>();
          metrics.put("2",avg(usageField));
          metrics.put("3",max(allocatableField));

          Map<String, Aggregation> histrogramMap = new HashMap<>();
          histrogramMap.put("1", dateHistrogram(interval,start,end,metrics));


          SearchRequest searchRequest = SearchRequest.of(s->s
                  .index(index)
                  .size(0)
                  .query(nodeQuery(hostName,start,end,"kubernetes.node", "kubernetes.state_node"))
                  .aggregations("0", termsByKey("kubernetes.node.name",10000,histrogramMap)));

          SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);
          return processCpuUsage(searchResponse,interval);
    }

    public Map<String, List<Map<String,Object>>> processCpuUsage(SearchResponse<Void> response, String interval){
        Map<String, List<Map<String, Object>>> result = new HashMap<>();

        StringTermsAggregate nodeTerms = response.aggregations().get("0").sterms();
        for(StringTermsBucket nodeBucket: nodeTerms.buckets().array()){

            String nodeName = nodeBucket.key().stringValue();
            DateHistogramAggregate dateHistogramAggregate = nodeBucket.aggregations().get("1").dateHistogram();

            for(DateHistogramBucket dateHistogramBucket: dateHistogramAggregate.buckets().array()) {

                long epochMillis = dateHistogramBucket.key();
                String timeBucketKey = CommonUtils.dateTimeFormatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
                timeBucketKey = CommonUtils.formatTime(timeBucketKey,interval);
                AvgAggregate usageAvg = dateHistogramBucket.aggregations().get("2").avg();
                MaxAggregate allocatableMax = dateHistogramBucket.aggregations().get("3").max();

                double usage = finite(usageAvg.value());
                double usageCores = usage / 1_000_000_000d;
                double allocatable = finite(allocatableMax.value());
                double pct = allocatable > 0 ? (usage*100.0)/allocatable : 0.0;

                Map<String,Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket",timeBucketKey);
                dataPoint.put("cpu_usage_nanocores",usageCores);
                dataPoint.put("cpu_allocatable_cores",allocatable);
                dataPoint.put("cpu_usage_pct",round2(pct));
                result.computeIfAbsent(nodeName,k->new ArrayList<>()).add(dataPoint);
            }
        }
        return result;
    }


    public Map<String, Map<String, Object>>  fetchPodsSummary(String hostname, String st, String et) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        String interval  = CommonUtils.getInterval(duration);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("pods_running", cardinality("kubernetes.pod.name"));
        metrics.put("pods_allocatable", topMetric("kubernetes.node.pod.allocatable.total"));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostname,start,end,"kubernetes.pod", "kubernetes.state_node"))
                .aggregations("0",terms("kubernetes.node.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return processPodsSummary(searchResponse);

    }

    public Map<String, Map<String, Object>> processPodsSummary(SearchResponse<Void> searchResponse){
        Map<String, Map<String,Object>> result = new HashMap<>();

        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("0").sterms();
        for(StringTermsBucket bucket :stringTermsAggregate.buckets().array()){
           CardinalityAggregate cardinalityAggregate = bucket.aggregations().get("pods_running").cardinality();
            FilterAggregate filterAgg = bucket.aggregations().get("pods_allocatable").filter();

            TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();
            FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();
           long pods_running = cardinalityAggregate.value();
           long pods_allocatable = value.longValue();

           double pods_usage_pct = pods_allocatable>0 ? (pods_running*100.0)/pods_allocatable :0.0;

           Map<String, Object> point = new HashMap<>();
           point.put("pods_running",pods_running);
            point.put("pods_allocatable",pods_allocatable);
            point.put("pods_usage_pct", round2(pods_usage_pct));
            result.put(bucket.key().stringValue(), point);
        }

        return result;

    }

    private Object extractMetric(StringTermsBucket bucket, String aggName) {

        FilterAggregate filterAgg = bucket.aggregations().get(aggName).filter();
        TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();
        if (topMetrics.top().isEmpty()) {
            return null;
        }
        FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();
        if (value.isString()) {
            return value.stringValue();
        }
        if (value.isBoolean()) {
            return value.booleanValue();
        }
        if (value.isLong()) {
            return value.longValue();
        }
        if (value.isDouble()) {
            return value.doubleValue();
        }
        return null;
    }

    private static double finite(double value) {
        return Double.isNaN(value) || Double.isInfinite(value) ? 0.0 : value;
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }


}
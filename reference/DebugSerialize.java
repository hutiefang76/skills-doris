import java.util.HashMap;
import java.util.Map;

import org.apache.doris.flink.sink.writer.serializer.DorisRecord;

/**
 * 测试 SimpleMongoSerializer 处理 MongoDB CDC 记录。
 */
public class DebugSerialize {
    public static void main(String[] args) throws Exception {
        // vehicle_gnss: fullDocument 已被 MongoDocParseFunction 解析为 ObjectNode（之前的问题场景）
        String parsedRecord = "{\"_id\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"operationType\":\"insert\",\"fullDocument\":{\"_id\":\"694e2823f99fa0030844590e\",\"gnssId\":{\"$numberLong\":\"6040\"},\"gnss_id\":{\"$numberLong\":\"6040\"},\"vehicleId\":\"NSBC2430002281B\",\"vehicle_id\":\"NSBC2430002281B\",\"timestamp\":{\"$numberLong\":\"1766729762000\"},\"latitude\":41.798769465439015,\"longitude\":123.64963753569249,\"speed\":1.6,\"course\":0.0},\"fullDocumentBeforeChange\":null,\"source\":{\"ts_ms\":0,\"snapshot\":\"true\"},\"ts_ms\":1772175732305,\"ns\":{\"db\":\"magnolia_uat\",\"coll\":\"vehicle_gnss_20251226\"},\"to\":null,\"documentKey\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"updateDescription\":null,\"clusterTime\":null,\"txnNumber\":null,\"lsid\":null}";

        // vehicle_gnss: 原始 CDC 格式（fullDocument 为 TextNode）
        String rawRecord = "{\"_id\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"operationType\":\"insert\",\"fullDocument\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}, \\\"gnssId\\\": {\\\"$numberLong\\\": \\\"6040\\\"}, \\\"vehicleId\\\": \\\"NSBC2430002281B\\\", \\\"timestamp\\\": {\\\"$numberLong\\\": \\\"1766729762000\\\"}, \\\"latitude\\\": 41.798769465439015, \\\"longitude\\\": 123.64963753569249, \\\"speed\\\": 1.6, \\\"course\\\": 0.0}\",\"fullDocumentBeforeChange\":null,\"source\":{\"ts_ms\":0,\"snapshot\":\"true\"},\"ts_ms\":1772175732305,\"ns\":{\"db\":\"magnolia_uat\",\"coll\":\"vehicle_gnss_20251226\"},\"to\":null,\"documentKey\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"updateDescription\":null,\"clusterTime\":null,\"txnNumber\":null,\"lsid\":null}";

        Map<String, String> tableMapping = new HashMap<>();
        tableMapping.put("magnolia_uat.vehicle_gnss_20251226", "ods_mongo_magnolia_uat.vehicle_gnss_20251226");

        SimpleMongoSerializer regularSerializer = new SimpleMongoSerializer(tableMapping, true, null, null);

        System.out.println("=== Test 1: Regular mode + ObjectNode fullDocument ===");
        testSerialize(regularSerializer, parsedRecord);

        System.out.println("\n=== Test 2: Regular mode + TextNode fullDocument (raw CDC) ===");
        testSerialize(regularSerializer, rawRecord);

        System.out.println("\n=== Test 3: Delete event ===");
        String deleteRecord = "{\"_id\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"operationType\":\"delete\",\"fullDocument\":null,\"fullDocumentBeforeChange\":null,\"source\":{\"ts_ms\":0,\"snapshot\":\"false\"},\"ts_ms\":1772175732305,\"ns\":{\"db\":\"magnolia_uat\",\"coll\":\"vehicle_gnss_20251226\"},\"to\":null,\"documentKey\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"694e2823f99fa0030844590e\\\"}}\",\"updateDescription\":null,\"clusterTime\":null,\"txnNumber\":null,\"lsid\":null}";
        testSerialize(regularSerializer, deleteRecord);

        System.out.println("\n=== Test 4: Flat mode (merged table) + TextNode fullDocument ===");
        Map<String, String> mergeMapping = new HashMap<>();
        mergeMapping.put("magnolia_uat.event_data", "ods_mongo_magnolia_uat.event_data");
        SimpleMongoSerializer flatSerializer = new SimpleMongoSerializer(mergeMapping, false,
                java.util.Arrays.asList("event_id", "vehicle_id", "device_id", "event_timestamp"),
                "event_timestamp");
        String mergedRecord = "{\"_id\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"abc123\\\"}}\",\"operationType\":\"insert\",\"fullDocument\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"abc123\\\"}, \\\"event_id\\\": \\\"c_vehicle_rtt\\\", \\\"event_timestamp\\\": {\\\"$numberLong\\\": \\\"1767212425421\\\"}, \\\"vehicle_id\\\": \\\"VIN001\\\", \\\"entity_id\\\": \\\"VIN001\\\", \\\"_shard_date\\\": \\\"2025-12-26\\\", \\\"event_time\\\": \\\"2025-12-26 10:00:00.000\\\", \\\"mongo_id\\\": \\\"abc123\\\", \\\"mongo_collection\\\": \\\"event_data_20251226\\\"}\",\"ns\":{\"db\":\"magnolia_uat\",\"coll\":\"event_data\"},\"documentKey\":\"{\\\"_id\\\": {\\\"$oid\\\": \\\"abc123\\\"}}\"}";
        testSerialize(flatSerializer, mergedRecord);
    }

    private static void testSerialize(SimpleMongoSerializer serializer, String record) {
        try {
            DorisRecord result = serializer.serialize(record);
            if (result == null) {
                System.out.println("[SKIP] record filtered out");
            } else {
                System.out.println("[OK] table=" + result.getTableIdentifier() + " data=" + new String(result.getRow()));
            }
        } catch (Exception e) {
            System.out.println("[FAIL] " + e.getClass().getSimpleName() + ": " + e.getMessage());
            e.printStackTrace();
        }
    }
}

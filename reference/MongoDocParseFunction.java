import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

/**
 * 预处理 MongoDB change stream 记录：
 * 1. 将 fullDocument / fullDocumentBeforeChange 从 JSON 字符串解析为 JSON 对象
 * 2. 将 fullDocument._id 从 Extended JSON ({$oid:...}) 展平为纯字符串
 * 3. 过滤掉 fullDocument 为 null 的事件
 */
@Slf4j
public class MongoDocParseFunction extends RichFlatMapFunction<String, String> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper mapper;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public void flatMap(String json, Collector<String> out) throws Exception {
        ObjectNode root = (ObjectNode) mapper.readTree(json);

        JsonNode fullDoc = root.get("fullDocument");
        if (fullDoc == null || fullDoc.isNull()) {
            return;
        }

        parseTextField(root, "fullDocument");
        parseTextField(root, "fullDocumentBeforeChange");

        // 展平 fullDocument._id: {"$oid":"xxx"} → "xxx"
        flattenDocId(root, "fullDocument");
        flattenDocId(root, "fullDocumentBeforeChange");

        // 验证 _id 存在
        JsonNode parsedDoc = root.get("fullDocument");
        if (parsedDoc != null && parsedDoc.isObject() && !parsedDoc.has("_id")) {
            log.error("[MISSING_ID] fullDocument has no _id! record: {}",
                    json.length() > 3000 ? json.substring(0, 3000) : json);
        }

        out.collect(mapper.writeValueAsString(root));
    }

    private void parseTextField(ObjectNode root, String field) throws Exception {
        JsonNode node = root.get(field);
        if (node != null && node.isTextual()) {
            root.set(field, mapper.readTree(node.asText()));
        }
    }

    /** 将 doc._id 从 MongoDB Extended JSON 展平为纯字符串，兼容 Doris 序列化器 */
    private void flattenDocId(ObjectNode root, String field) throws Exception {
        JsonNode docNode = root.get(field);
        if (docNode == null || !docNode.isObject()) return;
        ObjectNode doc = (ObjectNode) docNode;
        JsonNode idNode = doc.get("_id");

        if (idNode == null || idNode.isNull()) {
            // fullDocument 缺少 _id，从 documentKey 回填
            JsonNode dkNode = root.get("documentKey");
            if (dkNode != null) {
                JsonNode dk = dkNode.isTextual() ? mapper.readTree(dkNode.asText()) : dkNode;
                JsonNode dkId = dk.get("_id");
                if (dkId != null) {
                    idNode = dkId;
                }
            }
        }

        if (idNode == null || idNode.isNull()) return;

        if (idNode.isObject()) {
            // {"$oid":"xxx"} → "xxx", {"$numberLong":"123"} → "123", etc.
            JsonNode inner = idNode.fields().hasNext() ? idNode.fields().next().getValue() : null;
            doc.put("_id", inner != null ? inner.asText() : idNode.toString());
        } else {
            doc.put("_id", idNode.asText());
        }
    }
}

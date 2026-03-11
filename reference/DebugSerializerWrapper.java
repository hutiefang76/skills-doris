import lombok.extern.slf4j.Slf4j;
import org.apache.doris.flink.sink.writer.serializer.DorisRecord;
import org.apache.doris.flink.sink.writer.serializer.DorisRecordSerializer;

import java.io.IOException;

/**
 * 包装 DorisRecordSerializer，捕获并记录导致异常的记录。
 */
@Slf4j
public class DebugSerializerWrapper implements DorisRecordSerializer<String> {

    private static final long serialVersionUID = 1L;
    private final DorisRecordSerializer<String> delegate;

    public DebugSerializerWrapper(DorisRecordSerializer<String> delegate) {
        this.delegate = delegate;
    }

    @Override
    public DorisRecord serialize(String record) throws IOException {
        try {
            return delegate.serialize(record);
        } catch (Exception e) {
            log.error("[SERIALIZE_FAIL] {}: {} | record: {}", e.getClass().getSimpleName(), e.getMessage(),
                    record.length() > 5000 ? record.substring(0, 5000) : record);
            throw e;
        }
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }
}

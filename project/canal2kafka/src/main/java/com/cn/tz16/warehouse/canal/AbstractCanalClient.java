package com.cn.tz16.warehouse.canal;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;

import com.cn.tz16.warehouse.canal.utils.CanalConfigUtil;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 基类
 *
 * 源码来自 alibaba
 *
 * author: KING
 * description: 解析 canal 数据推送到 Kafka 抽象类
 * Date:Created in 2020-09-19 20:57
 *
 * 【实训任务27 / 阶段4 D4-2 订单链路②】
 * 通过 Canal TCP 订阅 MySQL binlog（shop.*，核心为 shop.order_goods），
 * 在 {@link #parseAndFormat} 中序列化为 CanalEntity JSON，
 * 发送到 Kafka topic=canal_test，供 FlinkWideTest 消费完成维度拉宽。
 */
public class AbstractCanalClient {

    protected final static Logger debugLogger = LoggerFactory.getLogger(AbstractCanalClient.class);

    protected final static Logger logger = LoggerFactory.getLogger(AbstractCanalClient.class);

    protected final static String DATE_FORMAT = "yyyy-MM-dd HH:mm:ss";

    protected volatile boolean running = false;

    protected Thread thread = null;

    protected CanalConnector connector;

    protected static String context_format = null;

    protected String client_id;

    protected String kafkaTopic = null;

    protected KafkaProducer<String, String> kafkaProducer = null;

    private long messageLength = 0;

    static {
        context_format = ">>>>>>>>>> canal client context <<<<<<<<<<";
    }

    public AbstractCanalClient(String client_id) {
        this(client_id, null);
    }

    public AbstractCanalClient(String client_id, CanalConnector connector) {
        this.client_id = client_id;
        this.connector = connector;
        this.kafkaTopic = CanalConfigUtil.kafka_topic;
        // 由子类实现，创建 Kafka 生产者
        this.kafkaProducer = createProducer();
    }

    /**
     * 创建 Kafka 生产者，交由子类实现。
     */
    public KafkaProducer<String, String> createProducer() {
        return null;
    }

    /**
     * 启动客户端。
     */
    public void start() {
        if (connector == null) {
            throw new IllegalStateException("canal connector 不能为空");
        }
        if (running) {
            return;
        }
        running = true;
        MDC.put("client_id", client_id);
        thread = new Thread(new Runnable() {
            public void run() {
                process();
            }
        });
        thread.start();
    }

    /**
     * 关闭客户端。
     */
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        if (thread != null) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                // ignore
            }
        }
        if (kafkaProducer != null) {
            kafkaProducer.close();
        }
        if (connector != null) {
            connector.disconnect();
        }
        MDC.remove("client_id");
    }

    /**
     * 拉取数据的主循环。
     */
    protected void process() {
        int batchSize = 5 * 1024;
        // client 死循环，拉取数据
        while (running) {
            try {
                connector.connect();
                connector.subscribe(".*\\..*");
                // 回滚到上次 ack 的位置，避免与服务端 batchId 不同步
                connector.rollback();
                while (running) {
                    Message message = connector.getWithoutAck(batchSize); // 获取指定数量的数据
                    long batchId = message.getId();
                    int size = message.getEntries().size();

                    debugLogger.debug("pull message batchId {} and size {} and start process", batchId, size);

                    if (batchId == -1 || size == 0) {
                        try {
                            Thread.sleep(1000);
                        } catch (InterruptedException e) {
                            // ignore
                        }
                    } else {
                        processEntry(message.getEntries());
                    }

                    connector.ack(batchId);
                }
            } catch (Exception e) {
                logger.error("process error!", e);
                // 出异常时回滚 + 断开，重置通道状态，避免 protobuf 流错位
                try {
                    connector.rollback();
                } catch (Exception ignore) {
                    // ignore
                }
                try {
                    connector.disconnect();
                } catch (Exception ignore) {
                    // ignore
                }
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    // ignore
                }
            }
        }
    }

    /**
     * 处理一批 Entry。
     */
    protected void processEntry(List<CanalEntry.Entry> entries) {
        for (CanalEntry.Entry entry : entries) {

            // 只处理 ROWDATA 数据
            if (entry.getEntryType() == CanalEntry.EntryType.TRANSACTIONBEGIN
                    || entry.getEntryType() == CanalEntry.EntryType.TRANSACTIONEND) {
                continue;
            }

            CanalEntry.RowChange rowChange;
            try {
                rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
            } catch (Exception e) {
                throw new RuntimeException("parse event has an error , data:" + entry.toString(), e);
            }

            CanalEntry.EventType eventType = rowChange.getEventType();

            // DDL 和 QUERY 语句跳过
            if (eventType == CanalEntry.EventType.QUERY || rowChange.getIsDdl()) {
                logger.info("sql ----> " + rowChange.getSql());
                continue;
            }

            parseAndFormat(entry, rowChange);
        }
    }

    /**
     * 把一条 Entry 转成 JSON 并发送到 Kafka。
     *
     * 输出格式必须与 Flink 侧 CanalEntity 的解析保持一致：
     * {"event_type":..,"exe_time":..,"cur_time":..,"binlog":..,"table":"shop.orders","cols":[{val,col,type}]}
     */
    private void parseAndFormat(CanalEntry.Entry entry, CanalEntry.RowChange rowChange) {

        CanalEntry.Header header = entry.getHeader();
        CanalEntry.EventType eventType = rowChange.getEventType();

        String binlog = buildPositionForDump(entry);
        int binlogsize = 0;

        logger.info("the number of data list is {}", rowChange.getRowDatasList().size());

        for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {

            JSONObject rowJson = new JSONObject();
            rowJson.put("binlog", binlog + ":" + binlogsize);
            // 表名要带库名，Flink 侧按 "shop.orders" / "shop.order_goods" 过滤
            rowJson.put("table", header.getSchemaName() + "." + header.getTableName());
            rowJson.put("exe_time", String.valueOf(header.getExecuteTime()));
            rowJson.put("cur_time", String.valueOf(new Date().getTime()));
            rowJson.put("event_type", eventType.toString());

            JSONArray collsion;
            if (eventType == CanalEntry.EventType.INSERT) {
                // 新增：直接取新增后的列
                collsion = getCollsion(rowData.getAfterColumnsList());
            } else if (eventType == CanalEntry.EventType.UPDATE) {
                // 修改：合并修改前与修改后，保证下游能拿到完整的一行
                collsion = getCollsion(rowData.getBeforeColumnsList(), rowData.getAfterColumnsList());
            } else {
                // 删除：只有修改前的列
                collsion = getCollsion(rowData.getBeforeColumnsList());
            }
            rowJson.put("cols", collsion);

            String message = rowJson.toJSONString();
            messageLength += message.getBytes().length;

            logger.info("kafka send {} start ; topic={}", eventType, kafkaTopic);
            debugLogger.debug("kafka send message : {}", message);

            // [D4-2②] 将 binlog 变更 JSON 发送到 Kafka canal_test
            if (kafkaProducer != null) {
                kafkaProducer.send(new ProducerRecord<String, String>(kafkaTopic, message));
            } else {
                logger.warn("kafkaProducer 为空，消息未发送：{}", message);
            }

            binlogsize++;
        }
    }

    /**
     * 只有修改后的列（INSERT / DELETE 使用）。
     */
    private JSONArray getCollsion(List<CanalEntry.Column> afterCols) {
        JSONArray collsion = new JSONArray();
        if (afterCols == null) {
            return collsion;
        }
        for (CanalEntry.Column column : afterCols) {
            JSONObject colJson = new JSONObject();
            colJson.put("col", column.getName());
            colJson.put("val", column.getValue());
            colJson.put("type", column.getMysqlType());
            collsion.add(colJson);
        }
        return collsion;
    }

    /**
     * 合并修改前与修改后的列（UPDATE 使用）。
     *
     * 正常情况下修改前和修改后的值是一一对应的，而且发生修改的列并不会太多。
     * 这里以列名为准做合并：先放入修改前的值，再用修改后的值覆盖，
     * 这样无论 Canal 只推了变更列还是推了全部列，下游都能拿到完整数据。
     */
    private JSONArray getCollsion(List<CanalEntry.Column> beforeCols, List<CanalEntry.Column> afterCols) {
        Map<String, CanalEntry.Column> merged = new LinkedHashMap<String, CanalEntry.Column>();
        if (beforeCols != null) {
            for (CanalEntry.Column column : beforeCols) {
                merged.put(column.getName(), column);
            }
        }
        if (afterCols != null) {
            for (CanalEntry.Column column : afterCols) {
                merged.put(column.getName(), column);
            }
        }

        JSONArray collsion = new JSONArray();
        for (CanalEntry.Column column : merged.values()) {
            JSONObject colJson = new JSONObject();
            colJson.put("col", column.getName());
            colJson.put("val", column.getValue());
            colJson.put("type", column.getMysqlType());
            collsion.add(colJson);
        }
        return collsion;
    }

    /**
     * 打印批次概要信息。
     */
    private void printSummary(Message message, long batchId, int size) {
        long memsize = 0;
        for (CanalEntry.Entry entry : message.getEntries()) {
            memsize += entry.getHeader().getEventLength();
        }

        String startPosition = null;
        String endPosition = null;
        if (message.getEntries() != null && !message.getEntries().isEmpty()) {
            startPosition = buildPositionForDump(message.getEntries().get(0));
            endPosition = buildPositionForDump(message.getEntries().get(message.getEntries().size() - 1));
        }

        SimpleDateFormat format = new SimpleDateFormat(DATE_FORMAT);
        logger.info(context_format + " Batch Id [{}] count [{}] memsize [{}] Time : {};Start [{}]; End [{}]",
                new Object[]{batchId, size, memsize, format.format(new Date()), startPosition, endPosition});
    }

    /**
     * 构造 binlog 位置信息。
     */
    protected String buildPositionForDump(CanalEntry.Entry entry) {
        CanalEntry.Header header = entry.getHeader();
        SimpleDateFormat format = new SimpleDateFormat(DATE_FORMAT);
        return header.getLogfileName() + ":"
                + header.getLogfileOffset() + ":"
                + header.getExecuteTime() + ":"
                + format.format(new Date(header.getExecuteTime()));
    }
}

package com.cn.tz16.warehouse.canal;

import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.client.CanalConnectors;
import com.alibaba.otter.canal.protocol.CanalEntry;

import com.cn.tz16.warehouse.canal.utils.CanalConfigUtil;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Properties;

/**
 * ClusterCanalClient：AbstractCanalClient 实现类。
 *
 * 连接 Canal（单机直连或集群 zk），把 binlog 变更转成 JSON 推到 Kafka 的 canal_test。
 *
 * author: KING
 * description:
 * Date:Created in 2020-09-19 20:57
 */
public class ClusterCanalClient extends AbstractCanalClient {

    private static String kafkaConfigPath = "kafka-server-config.properties";

    public ClusterCanalClient(String client_id) {
        super(client_id);
    }

    public ClusterCanalClient(String client_id, CanalConnector connector) {
        super(client_id, connector);
    }

    /**
     * 创建 kafka 生产者。
     */
    @Override
    public KafkaProducer<String, String> createProducer() {
        // 加载 kafka 配置文件
        Properties props = new Properties();
        try {
            // 用 getResourceAsStream 读取，打成 jar 后同样可用
            props.load(ClusterCanalClient.class.getClassLoader().getResourceAsStream(kafkaConfigPath));
        } catch (IOException e) {
            e.printStackTrace();
        }
        return new KafkaProducer<String, String>(props);
    }

    @Override
    public void start() {
        super.start();
    }

    @Override
    public void stop() {
        super.stop();
    }

    @Override
    protected void process() {
        super.process();
    }

    @Override
    protected void processEntry(List<CanalEntry.Entry> entries) {
        super.processEntry(entries);
    }

    @Override
    protected String buildPositionForDump(CanalEntry.Entry entry) {
        return super.buildPositionForDump(entry);
    }

    /**
     * 启动入口。
     */
    public static void main(String[] args) {
        // 创建连接（直连 hadoop-13:11111，destination 为 shop）
        CanalConnector connector = CanalConnectors.newSingleConnector(
                new InetSocketAddress("hadoop-13", 11111),
                CanalConfigUtil.canal_destinations, "", "");

        final ClusterCanalClient client = new ClusterCanalClient(CanalConfigUtil.client_id, connector);
        client.start();

        // 关闭钩子：Ctrl+C 时优雅退出
        Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
            public void run() {
                try {
                    client.stop();
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        }));

        // 主线程挂起，防止进程退出
        while (true) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                break;
            }
        }
    }
}

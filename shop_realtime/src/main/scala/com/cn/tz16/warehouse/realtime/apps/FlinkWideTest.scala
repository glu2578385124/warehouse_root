package com.cn.tz16.warehouse.realtime.apps

import java.util.Properties

import com.cn.tz16.warehouse.realtime.bean.CanalEntity
import com.cn.tz16.warehouse.realtime.process.{OrderDetailWideBizProcess, OrderDruidProcess}
import com.cn.tz16.warehouse.realtime.utils.GlobalConfigUtil
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.scala.createTypeInformation
import org.apache.flink.streaming.api.scala.{DataStream, StreamExecutionEnvironment}
import org.apache.flink.streaming.connectors.kafka.{FlinkKafkaConsumer011, FlinkKafkaProducer011}
import org.apache.flink.api.scala._

/**
 * 任务27 HBase 指标同步 / 订单实时宽表 —— Flink 实时计算主程序。
 *
 * 消费 Kafka canal_test 中的 Canal 消息，解析为 [[CanalEntity]]，
 * 交由 [[OrderDetailWideBizProcess]] 完成维度拉宽并写入 HBase 的 dwd_order_detail 表。
 *
 * 阶段4 成果物映射（供组长合并评审材料）：
 *   D4-2 实时指标成果：订单链路 Canal→Kafka→Flink→HBase 中的 Flink 实时计算入口；
 *   D4-3 实时宽表与 OLAP 查询：本作业产出 HBase 订单明细宽表 dwd_order_detail（HBase 宽表部分）。
 * 边界说明：Phoenix SQL 查询对应任务28、Druid 对应任务29、可视化大屏对应任务30，均不在本类/任务27范围内。
 *
 * 【任务29 扩展（分支 task29-druid）】在上面 HBase 宽表链路之外，新增一条并列分支：
 *   shop.orders → [[OrderDruidProcess]] → JSON → Kafka dws_od → Druid 实时摄取 → SQL 查询。
 *   两条分支共享同一 Flink 作业；HBase 阻塞或失败也会影响订单流及 Druid 输出。
 */
object FlinkWideTest {

  def main(args: Array[String]): Unit = {
    // 1. 获取执行环境
    val env: StreamExecutionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    // Kafka 在成功检查点后提交消费位置，生产者的 AT_LEAST_ONCE 也需要检查点。
    env.enableCheckpointing(10000L)
    env.getCheckpointConfig.setMinPauseBetweenCheckpoints(10000L)

    // 2. Kafka 消费者配置
    val properties: Properties = new Properties
    properties.setProperty("bootstrap.servers", GlobalConfigUtil.`bootstrap.servers`)
    properties.setProperty("zookeeper.connect", GlobalConfigUtil.`zookeeper.connect`)
    properties.setProperty("group.id", "FlinkWideTest")
    properties.setProperty("enable.auto.commit", GlobalConfigUtil.`enable.auto.commit`)
    properties.setProperty("auto.commit.interval.ms", GlobalConfigUtil.`auto.commit.interval.ms`)
    properties.setProperty("auto.offset.reset", GlobalConfigUtil.`auto.offset.reset`)
    properties.setProperty("key.serializer", GlobalConfigUtil.`key.serializer`)
    properties.setProperty("key.deserializer", GlobalConfigUtil.`key.deserializer`)

    // 3. 订阅 canal_test，得到 JSON 字符串流
    val canalJsonDataStream: DataStream[String] =
      env.addSource(new FlinkKafkaConsumer011[String](
        GlobalConfigUtil.`input.topic.canal`, new SimpleStringSchema(), properties))

    // 4. JSON 字符串解析为 CanalEntity
    val canalEntityDataStream: DataStream[CanalEntity] =
      canalJsonDataStream.map(json => CanalEntity(json))

    // 5. 【任务27】维度拉宽并写入 HBase
    OrderDetailWideBizProcess.process(canalEntityDataStream)

    // 6. 【任务29】订单表清洗成 JSON，写入 Kafka dws_od，供 Druid 实时摄取
    val orderJsonDataStream: DataStream[String] = OrderDruidProcess.process(canalEntityDataStream)
    orderJsonDataStream.addSink(new FlinkKafkaProducer011[String](
      GlobalConfigUtil.`output.topic`, new SimpleStringSchema(), properties))

    // 7. 执行
    env.execute("FlinkWideTest")
  }
}

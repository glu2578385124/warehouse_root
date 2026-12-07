package com.cn.tz16.warehouse.realtime.process

import com.alibaba.fastjson.JSON
import com.alibaba.fastjson.serializer.SerializerFeature
import com.cn.tz16.warehouse.realtime.bean.{CanalEntity, OrderDBEntity}
import com.cn.tz16.warehouse.realtime.utils.MapTranUtil
import org.apache.flink.streaming.api.scala.{DataStream, _}

/**
 * 任务29 Druid 实时 OLAP：订单数据清洗处理。
 *
 * 输入是 Canal 采集到的 binlog 消息流，输出是订单实体的 JSON 字符串流，
 * 由 FlinkWideTest 写入 Kafka 的 dws_od 主题，供 Druid 实时摄取。
 *
 * author: KING
 * description: orders 订单表处理类
 * Date:Created in 2020-09-25 15:21
 */
object OrderDruidProcess {

  def process(canalEntityDataStream: DataStream[CanalEntity]): DataStream[String] = {

    // 只处理订单数据
    val orderCanalEntityDataStream: DataStream[CanalEntity] =
      canalEntityDataStream.filter(canalEntity => {
        canalEntity.table == "shop.orders"
      })

    // 调试用：确认有订单消息流入（指导书原样保留，联调后可注释）
    orderCanalEntityDataStream.print("1111111111")

    val orderDBEntityDataStream: DataStream[OrderDBEntity] =
      orderCanalEntityDataStream.map(canalEntity => {
        // java Map 转 scala Map
        OrderDBEntity(MapTranUtil.toScalaImmutableMap(canalEntity.colMap))
      })

    val orderJSONDataStream: DataStream[String] = orderDBEntityDataStream.map(orderEntity => {
      JSON.toJSONString(orderEntity, SerializerFeature.DisableCircularReferenceDetect)
    })

    orderJSONDataStream
  }
}

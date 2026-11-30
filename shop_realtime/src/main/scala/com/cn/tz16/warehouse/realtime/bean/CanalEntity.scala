package com.cn.tz16.warehouse.realtime.bean

import java.util

import com.alibaba.fastjson.{JSON, JSONArray, JSONObject}

/**
 * Canal 消息实体类。
 *
 * 对应 Kafka 中 canal 采集到的单条 binlog 变更 JSON，形如：
 * {{{
 * {
 *   "event_type": "UPDATE",
 *   "exe_time": "1568798836000",
 *   "cur_time": "1568798837172",
 *   "binlog": "mysql-bin.000001.304996",
 *   "cols": [
 *     {"val": "531", "col": "orderId", "type": "bigint(11)"},
 *     {"val": "1213742", "col": "orderNo", "type": "varchar(20)"}
 *   ],
 *   "table": "shop.orders"
 * }
 * }}}
 *
 * author: KING
 * description: 封装消息的实体
 * Date:Created in 2020-09-21 20:28
 */
case class CanalEntity(event_type: String, // 事件类型 INSERT/UPDATE/DELETE
                       exe_time: Long, // SQL 语句的执行时间
                       cur_time: Long, // Canal 采集数据到 Kafka 的时间
                       binlog: String, // binlog 文件名
                       table: String, // 表名，例如 shop.orders
                       colMap: util.Map[String, ColValueType]) // 可能发生变化的列

object CanalEntity {

  /**
   * 将 JSON 字符串转为 CanalEntity 实体对象。
   */
  def apply(json: String): CanalEntity = {
    // 1. 将 JSON 字符串转为 json 对象
    val jsonObject: JSONObject = JSON.parseObject(json)

    // 2. 解析 5 个字段
    val event_type = jsonObject.getString("event_type")
    val exe_time = jsonObject.getString("exe_time")
    val cur_time = jsonObject.getString("cur_time")
    val binlog = jsonObject.getString("binlog")
    val table = jsonObject.getString("table")

    // 3. 解析 cols 数据，解析为数组字符串
    val cols = jsonObject.getString("cols")
    val jsonArray: JSONArray = JSON.parseArray(cols)

    val map: util.HashMap[String, ColValueType] = new util.HashMap[String, ColValueType]()

    // 遍历 jsonArray
    for (i <- 0 until jsonArray.size()) {
      val jsonObjectTemp: JSONObject = jsonArray.getJSONObject(i)
      val col = jsonObjectTemp.getString("col")
      val dataVal = jsonObjectTemp.getString("val")
      val dataType = jsonObjectTemp.getString("type")
      map.put(col, ColValueType(col, dataVal, dataType))
    }

    CanalEntity(event_type, exe_time.toLong, cur_time.toLong, binlog, table, map)
  }
}

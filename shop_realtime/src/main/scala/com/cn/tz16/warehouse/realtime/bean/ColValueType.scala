package com.cn.tz16.warehouse.realtime.bean

/**
 * Canal 单列值类型。
 *
 * 对应 Canal 消息 cols 数组中的一个元素 {"col": "orderId", "val": "531", "type": "bigint(11)"}。
 *
 * @param col      列名
 * @param value    列值
 * @param dataType 列在 MySQL 中的类型
 */
case class ColValueType(col: String, // 列名
                        value: String, // 列值
                        dataType: String) // 列类型

package com.cn.tz16.warehouse.hbase

import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory}

/**
 * HBase 连接配置（单例）。
 *
 * 加载 classpath 下的 hbase-site.xml，并显式兜底 ZooKeeper 关键参数，
 * 供 [[com.cn.tz16.warehouse.realtime.process.OrderDetailWideBizProcess]] 写入 dwd_order_detail 使用。
 *
 * 【实训任务27 / 阶段4 D4-3】订单实时宽表 dwd_order_detail 的写入连接，
 * ZooKeeper quorum=hadoop-11,hadoop-12,hadoop-13:2181，znode=/hbase。
 */
object HbaseConf {

  @volatile private var connection: Connection = _

  /**
   * 获取单例对象。
   */
  def getInstance(): HbaseConf.type = HbaseConf

  /**
   * 获取 HBase 连接（懒加载，全局复用一个连接）。
   */
  def getConnection: Connection = {
    if (connection == null || connection.isClosed) {
      synchronized {
        if (connection == null || connection.isClosed) {
          // HBaseConfiguration.create() 会自动加载 classpath 中的 hbase-site.xml
          val conf = HBaseConfiguration.create()
          // 显式兜底，保证缺失配置文件时也能连接
          conf.set("hbase.zookeeper.quorum", "hadoop-11,hadoop-12,hadoop-13")
          conf.set("hbase.zookeeper.property.clientPort", "2181")
          conf.set("zookeeper.znode.parent", "/hbase")
          connection = ConnectionFactory.createConnection(conf)
        }
      }
    }
    connection
  }
}

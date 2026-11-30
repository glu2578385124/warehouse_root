package com.cn.tz16.warehouse.realtime.process

import com.cn.tz16.warehouse.hbase.HbaseConf
import com.cn.tz16.warehouse.realtime.bean._
import com.cn.tz16.warehouse.realtime.utils.RedisUtil
import org.apache.flink.api.scala._
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala.DataStream
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.TableName
import org.apache.hadoop.hbase.client.{Connection, Put, Table}
import org.apache.hadoop.hbase.util.Bytes
import redis.clients.jedis.Jedis

import java.text.SimpleDateFormat
import java.util.Date
import java.util.concurrent.TimeUnit

/**
 * 任务28 事实表拉宽实现类。
 *
 * 订阅 Kafka 中 shop.order_goods 的 binlog 变更，按 5 秒滚动窗口攒批，
 * 到 Redis 的维度表（商品/分类/店铺/机构）里逐条补齐维度字段，
 * 组装成 [[OrderGoodsWideEntity]] 后写入 HBase 的 dwd_order_detail 表。
 *
 * author: KING
 * description: 事实表拉宽实现
 * Date:Created in 2020-09-21 21:12
 */
object OrderDetailWideBizProcess {

  def process(canalEntityDataStream: DataStream[CanalEntity]): Unit = {

    // 只处理订单详情数据
    val orderGoodsCanalEntityDataStream: DataStream[CanalEntity] =
      canalEntityDataStream.filter(canalEntity => {
        canalEntity.table == "shop.order_goods"
      })

    val orderGoodsWideEntityDataStream: DataStream[OrderGoodsWideEntity] =
      orderGoodsCanalEntityDataStream
        .timeWindowAll(Time.seconds(5))
        .apply((timeWindow, iterable, collector: Collector[OrderGoodsWideEntity]) => {

          println("===========进入拉宽任务")

          val jedis: Jedis = RedisUtil.getJedis()

          val iterator = iterable.iterator
          // 遍历迭代器，进行数据遍历，拉宽
          while (iterator.hasNext) {
            val canalEntity: CanalEntity = iterator.next()

            // 获取所有的关联字段（Canal 的 UPDATE 事件只带变更列，这里做空值保护）
            val ogId = valueOf(canalEntity, "ogId")
            val orderId = valueOf(canalEntity, "orderId")
            val goodsId = valueOf(canalEntity, "goodsId")
            val goodsNum = valueOf(canalEntity, "goodsNum")
            val goodsPrice = valueOf(canalEntity, "goodsPrice")

            // 与 redis 中的维度进行比较，拉宽
            val dimGoodsKey = "shop:dim_goods"

            if (jedis.hexists(dimGoodsKey, goodsId)) {
              // 获取商品维度数据
              val str: String = jedis.hget(dimGoodsKey, goodsId)
              val dimGoodsDBEntity: DimGoodsDBEntity = DimGoodsDBEntity(str)

              // 通过 goodsCatId 关联商品分类维度表（三级）
              val goodsCatJson: String = jedis.hget("shop:dim_goods_cats", dimGoodsDBEntity.goodsCatId + "")
              val thirdDimGoodsCatDBEntity: DimGoodsCatDBEntity = DimGoodsCatDBEntity(goodsCatJson)

              // 三级找二级
              val secondGoodsCatJson: String = jedis.hget("shop:dim_goods_cats", thirdDimGoodsCatDBEntity.parentId + "")
              val secondDimGoodsCatDBEntity: DimGoodsCatDBEntity = DimGoodsCatDBEntity(secondGoodsCatJson)

              // 二级找一级
              val firstGoodsCatJson: String = jedis.hget("shop:dim_goods_cats", secondDimGoodsCatDBEntity.parentId + "")
              val firstDimGoodsCatDBEntity: DimGoodsCatDBEntity = DimGoodsCatDBEntity(firstGoodsCatJson)

              // 拉宽店铺维度
              val shopJson: String = jedis.hget("shop:dim_shops", dimGoodsDBEntity.shopId + "")
              val dimShopsDBEntity: DimShopsDBEntity = DimShopsDBEntity(shopJson)

              // 店铺找 city
              val cityOrgJson: String = jedis.hget("shop:dim_org", dimShopsDBEntity.areaId + "")
              val cityDimOrgDBEntity: DimOrgDBEntity = DimOrgDBEntity(cityOrgJson)

              // city 找大区
              val regionOrgJson: String = jedis.hget("shop:dim_org", cityDimOrgDBEntity.parentId + "")
              val regionDimOrgDBEntity: DimOrgDBEntity = DimOrgDBEntity(regionOrgJson)

              // 构建大宽表
              val entity: OrderGoodsWideEntity = OrderGoodsWideEntity(
                ogId, orderId, goodsId, goodsNum, goodsPrice,
                dimGoodsDBEntity.goodsName,
                dimShopsDBEntity.shopId + "", thirdDimGoodsCatDBEntity.catId + "",
                thirdDimGoodsCatDBEntity.catName,
                secondDimGoodsCatDBEntity.catId + "", secondDimGoodsCatDBEntity.catName,
                firstDimGoodsCatDBEntity.catId + "", firstDimGoodsCatDBEntity.catName,
                dimShopsDBEntity.areaId + "", dimShopsDBEntity.shopName, dimShopsDBEntity.shopCompany,
                cityDimOrgDBEntity.orgId + "", cityDimOrgDBEntity.orgName,
                regionDimOrgDBEntity.orgId + "", regionDimOrgDBEntity.orgName
              )
              collector.collect(entity)

              val sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
              println(sdf.format(new Date(timeWindow.getStart)) + " " + sdf.format(new Date(timeWindow.getEnd)))
            }
          }

          jedis.close()
        })

    // 写入 hbase：source -> transform -> sink
    orderGoodsWideEntityDataStream.addSink(new RichSinkFunction[OrderGoodsWideEntity] {

      var connection: Connection = _

      override def open(parameters: Configuration): Unit = {
        // 定义 hbase 连接
        connection = HbaseConf.getInstance().getConnection
        println("初始化 hbase 连接=========" + connection)
      }

      override def close(): Unit = {
        // hbase 关闭
        if (connection != null && !connection.isClosed) {
          connection.close()
        }
      }

      override def invoke(orderGoodsWideEntity: OrderGoodsWideEntity, context: SinkFunction.Context[_]): Unit = {
        // 实现数据处理逻辑
        // 1. 获取 table
        val table: Table = connection.getTable(TableName.valueOf("dwd_order_detail"))

        // 构建 put 对象
        val rowkey = Bytes.toBytes(orderGoodsWideEntity.ogId)
        val put = new Put(rowkey)
        val colFamilyName = Bytes.toBytes("detail")

        // 往 put 中添加列
        put.addColumn(colFamilyName, Bytes.toBytes("ogId"), Bytes.toBytes(orderGoodsWideEntity.ogId))
        put.addColumn(colFamilyName, Bytes.toBytes("orderId"), Bytes.toBytes(orderGoodsWideEntity.orderId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsId"), Bytes.toBytes(orderGoodsWideEntity.goodsId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsNum"), Bytes.toBytes(orderGoodsWideEntity.goodsNum))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsPrice"), Bytes.toBytes(orderGoodsWideEntity.goodsPrice))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsName"), Bytes.toBytes(orderGoodsWideEntity.goodsName))
        put.addColumn(colFamilyName, Bytes.toBytes("shopId"), Bytes.toBytes(orderGoodsWideEntity.shopId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsThirdCatId"), Bytes.toBytes(orderGoodsWideEntity.goodsThirdCatId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsThirdCatName"), Bytes.toBytes(orderGoodsWideEntity.goodsThirdCatName))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsSecondCatId"), Bytes.toBytes(orderGoodsWideEntity.goodsSecondCatId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsSecondCatName"), Bytes.toBytes(orderGoodsWideEntity.goodsSecondCatName))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsFirstCatId"), Bytes.toBytes(orderGoodsWideEntity.goodsFirstCatId))
        put.addColumn(colFamilyName, Bytes.toBytes("goodsFirstCatName"), Bytes.toBytes(orderGoodsWideEntity.goodsFirstCatName))
        put.addColumn(colFamilyName, Bytes.toBytes("areaId"), Bytes.toBytes(orderGoodsWideEntity.areaId))
        put.addColumn(colFamilyName, Bytes.toBytes("shopName"), Bytes.toBytes(orderGoodsWideEntity.shopName))
        put.addColumn(colFamilyName, Bytes.toBytes("shopCompany"), Bytes.toBytes(orderGoodsWideEntity.shopCompany))
        put.addColumn(colFamilyName, Bytes.toBytes("cityId"), Bytes.toBytes(orderGoodsWideEntity.cityId))
        put.addColumn(colFamilyName, Bytes.toBytes("cityName"), Bytes.toBytes(orderGoodsWideEntity.cityName))
        put.addColumn(colFamilyName, Bytes.toBytes("regionId"), Bytes.toBytes(orderGoodsWideEntity.regionId))
        put.addColumn(colFamilyName, Bytes.toBytes("regionName"), Bytes.toBytes(orderGoodsWideEntity.regionName))

        table.put(put)
        table.close()
      }
    })
  }

  /**
   * 从 Canal 的列 Map 中取字符串值，列不存在时返回空串（避免 UPDATE 事件缺列导致 NPE）。
   */
  private def valueOf(canalEntity: CanalEntity, column: String): String = {
    val colValueType = canalEntity.colMap.get(column)
    if (colValueType == null) "" else colValueType.value
  }
}

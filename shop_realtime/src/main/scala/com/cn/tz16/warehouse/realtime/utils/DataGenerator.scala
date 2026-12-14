package com.cn.tz16.warehouse.realtime.utils

import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet}
import java.text.SimpleDateFormat
import java.util.{Date, UUID}

import org.apache.commons.codec.digest.DigestUtils
import org.slf4j.LoggerFactory

import scala.util.Random

/**
 * 任务29 订单数据生成器。
 *
 * 往 MySQL 的 shop 库循环写入 orders（订单）与 order_goods（订单明细）数据，
 * 由 Canal 抓取 binlog 推到 Kafka，驱动后面两条实时链路：
 *   orders      --> Kafka canal_test --> FlinkWideTest --> dws_od --> Druid
 *   order_goods --> Kafka canal_test --> 拉宽 --> HBase dwd_order_detail
 *
 * 注意：执行前请确认 MySQL 连接串、账号密码与目标表结构一致。
 *
 * author: KING
 * description: 订单数据生成器
 * Date:Created in 2020-09-25 20:10
 */
object DataGenerator {

  private val LOG = LoggerFactory.getLogger(DataGenerator.getClass)

  private val formater = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")

  // 数据库连接（按实训环境修改）
  private val URL = "jdbc:mysql://hadoop-13:3306/shop?useUnicode=true&characterEncoding=utf-8"
  private val USER = "warehouse"
  private val PASSWORD = "Shucang@2026"

  // ===== 订单数据 =====
  private val usernames = List("张三", "李四", "王五", "赵六", "田七", "天下")

  private val userAddrs = List(
    "北京市朝阳区大屯路 3 号", "北京市海淀区中关村创业大街 4M 咖啡",
    "安徽省 芜湖市 芜湖县", "吉林省 白山市 抚松县", "广西壮族自治区 贺州地区 贺州市",
    "安徽省 马鞍山市 金家庄区", "广东省 惠州市 龙门县", "新疆维吾尔自治区省直辖行政单位 石河子市",
    "黑龙江省 齐齐哈尔市 龙江县", "上海市 市辖区 静安区", "福建省 泉州市 惠安县",
    "江苏省 无锡市 北塘区", "江苏省 泰州市 兴化市", "四川省 成都市 锦江区",
    "福建省 泉州市 鲤城区", "上海市 市辖区 浦东新区"
  )

  private val userPhones = List(
    "189****5225", "152****5535", "155****2375", "182****8771", "137****9662",
    "182****2232", "156****1679", "187****9264", "186****8800", "186****6506",
    "150****5112", "185****1531", "134****2220", "130****2806", "138****8179",
    "135****5372", "130****2238", "186****4005", "159****8894", "188****6010",
    "185****6931", "188****0070", "136****8632", "155****5533", "152****7176",
    "159****1050"
  )

  private val orderRemarks = List("加急", "加急", "周末不送货", "任意时间配送", "仅工作时间配送")

  private val searchKeys = List("节日礼品", "养生", "美白", "防晒", "iphone x", "华为", "AirPods")

  private val orderSrcs = List(0, 1, 2, 3, 4)
  private val orderStatus = List(-3, -2, -1, 0, 1, 2)
  private val shopIds = (1 to 12).toList
  private val userIds = (1 to 12).toList
  // shop.areas province IDs: 1 is missing; 36 is a city.
  private val areaIds = (2 to 35).toList
  private val goodsIds = List(100196, 100153, 100055, 100058, 100087)

  // ===== 日志数据 =====
  private val os = List("Win32", "IOS", "Android")
  private val types = List(1, 2, 3)
  private val refers = List(
    "http://www.shop.com",
    "https://jiadian.shop.com",
    "https://list.shop.com/list.html?cat=",
    "https://baby.shop.com"
  )
  private val urls = List(
    "http://item.shop.com/p/43891413.html",
    "http://item.shop.com/p/89243132.html",
    "http://item.shop.com/p/34345451.html",
    "http://cart.shop.com/addToCart.html?rcd=1&pid=100000679481&pc=1&eb=1&rid=1567598858113&em=",
    "https://buy.shop.com/shopping/order/getOrderInfo",
    "https://buy.shop.com/shopping/list",
    "https://buy.shop.com/shopping/goodsIds=2133434",
    "https://order.shop.com/center/list.action"
  )
  private val guids = (1 to 12).map(i => DigestUtils.md5Hex(i.toString)).toList

  def main(args: Array[String]): Unit = {
    Class.forName("com.mysql.jdbc.Driver")
    val connection: Connection = DriverManager.getConnection(URL, USER, PASSWORD)

    // 用法：DataGenerator [条数] [间隔毫秒]
    //   条数 > 0 表示造够这么多条就退出；条数 <= 0 表示无限循环，直到手动停止
    //   间隔默认 50ms，传更小的值可以加快写入
    // 例：DataGenerator 20       小批量验证，跑 20 条就退出
    //     DataGenerator 0 100    每 100ms 写一单，一直跑（实时大屏演示用）
    val maxCount: Int = if (args.length > 0) args(0).toInt else 10000
    val intervalMs: Long = if (args.length > 1) args(1).toLong else 50L
    val infinite: Boolean = maxCount <= 0

    LOG.info("开始造数，{}，间隔 {}ms",
      if (infinite) "无限循环（手动停止）" else s"目标条数：$maxCount", intervalMs)

    var count = 1
    while (infinite || count < maxCount) {
      try {
        // 日志数据（任务24 用户行为指标用），需要时取消注释
        // insertLogs(connection)

        insertOrders(connection)
        LOG.info("==== 新增 order 数据：{} 条。 ====", count)

        if (intervalMs > 0) {
          Thread.sleep(intervalMs)
        }
      } catch {
        case e: Exception => e.printStackTrace()
      }
      count = count + 1
    }

    connection.close()
  }

  /**
   * 插入一条订单，并连带插入两条订单明细。
   */
  def insertOrders(connection: Connection): Unit = {
    var maxId: Long = 0
    var ps: PreparedStatement = null
    var rs: ResultSet = null

    val sql =
      """
        |INSERT INTO `orders` (
        |  `orderId`, `orderNo`, `shopId`, `userId`, `orderStatus`, `goodsMoney`,
        |  `deliverType`, `deliverMoney`, `totalMoney`, `realTotalMoney`, `payType`, `isPay`,
        |  `areaId`, `areaIdPath`, `userName`, `userAddress`, `userPhone`, `orderScore`,
        |  `isInvoice`, `invoiceClient`, `orderRemarks`, `orderSrc`, `needPay`, `payRand`,
        |  `orderType`, `isRefund`, `isAppraise`, `cancelReason`, `rejectReason`, `rejectOtherReason`,
        |  `isClosed`, `goodsSearchKeys`, `orderunique`, `receiveTime`, `deliveryTime`, `tradeNo`,
        |  `dataFlag`, `createTime`, `settlementId`, `commissionFee`, `scoreMoney`, `useScore`,
        |  `orderCode`, `extraJson`, `orderCodeTargetId`, `noticeDeliver`, `invoiceJson`, `lockCashMoney`,
        |  `payTime`, `isBatch`, `totalPayFee`
        |) VALUES (
        |  ?,?,?,?,?,?,?,?,?,?,
        |  ?,?,?,?,?,?,?,?,?,?,
        |  ?,?,?,?,?,?,?,?,?,?,
        |  ?,?,?,?,?,?,?,?,?,?,
        |  ?,?,?,?,?,?,?,?,?,?,
        |  ?
        |)
        |""".stripMargin

    try {
      // 取当前最大订单 id，保证 orderId 连续且不重复
      ps = connection.prepareStatement("SELECT MAX(orderId) FROM orders")
      rs = ps.executeQuery()
      if (rs.next()) {
        maxId = rs.getLong(1)
      }
      rs.close()
      ps.close()

      val orderId: Long = maxId + 1
      val now: Long = System.currentTimeMillis()
      val money: Double = Math.floor(Math.random() * 999 + 1)

      ps = connection.prepareStatement(sql)

      // 1-10
      ps.setLong(1, orderId)
      ps.setString(2, orderId.toString + getFixLengthString(5))
      ps.setLong(3, shopIds(randInt(shopIds.size)))
      ps.setLong(4, userIds(randInt(userIds.size)))
      ps.setInt(5, orderStatus(randInt(orderStatus.size)))
      ps.setDouble(6, money)
      ps.setInt(7, randInt(2))
      ps.setDouble(8, money)
      ps.setDouble(9, money)
      ps.setDouble(10, money)
      // 11-20
      ps.setInt(11, randInt(5) + 1)
      ps.setInt(12, randInt(2))
      ps.setInt(13, areaIds(randInt(areaIds.size)))
      ps.setString(14, areaIds(randInt(areaIds.size)).toString)
      ps.setString(15, usernames(randInt(usernames.size)))
      ps.setString(16, userAddrs(randInt(userAddrs.size)))
      ps.setString(17, userPhones(randInt(userPhones.size)))
      ps.setInt(18, randInt(100))
      ps.setInt(19, randInt(2))
      ps.setString(20, null)
      // 21-30
      ps.setString(21, orderRemarks(randInt(orderRemarks.size)))
      ps.setInt(22, orderSrcs(randInt(orderSrcs.size)))
      ps.setDouble(23, Math.floor(Math.random() * 100 + 1))
      ps.setInt(24, randInt(2))
      ps.setInt(25, 0)
      ps.setInt(26, randInt(2))
      ps.setInt(27, randInt(2))
      ps.setInt(28, 0)
      ps.setInt(29, 0)
      ps.setString(30, null)
      // 31-40
      ps.setInt(31, 0)
      ps.setString(32, searchKeys(randInt(searchKeys.size)))
      ps.setString(33, UUID.randomUUID().toString)
      ps.setString(34, formater.format(new Date(now)))
      ps.setString(35, formater.format(new Date(now + 1000)))
      ps.setString(36, UUID.randomUUID().toString)
      ps.setInt(37, 1)
      ps.setString(38, formater.format(new Date(now + 30000)))
      ps.setInt(39, randInt(2))
      ps.setDouble(40, randInt(20) + 2)
      // 41-51
      ps.setDouble(41, 0.00)
      ps.setInt(42, 0)
      ps.setString(43, "order")
      ps.setString(44, null)
      ps.setInt(45, 0)
      ps.setInt(46, 0)
      ps.setString(47, null)
      ps.setDouble(48, 0.00)
      ps.setString(49, now.toString)
      ps.setInt(50, 0)
      ps.setInt(51, 1)

      ps.executeUpdate()

      // 一条订单挂两条明细，供任务28 的拉宽链路使用
      insertOrderGoods(connection, orderId, goodsIds(randInt(goodsIds.size)))
      insertOrderGoods(connection, orderId, goodsIds(randInt(goodsIds.size)))
    } catch {
      case e: Exception => e.printStackTrace()
    } finally {
      try {
        if (ps != null) ps.close()
      } catch {
        case e: Exception => e.printStackTrace()
      }
    }
  }

  /**
   * 插入一条订单明细（order_goods）。
   */
  def insertOrderGoods(connection: Connection, orderId: Long, goodsId: Int): Unit = {
    var ps: PreparedStatement = null

    val sql =
      """
        |INSERT INTO `order_goods` (
        |  `orderId`, `goodsId`, `goodsNum`, `goodsPrice`, `goodsName`, `goodsImg`, `goodsType`
        |) VALUES (
        |  ?,?,?,?,?,?,?
        |)
        |""".stripMargin

    try {
      ps = connection.prepareStatement(sql)
      ps.setLong(1, orderId)
      ps.setInt(2, goodsId)
      ps.setInt(3, randInt(5) + 1)
      ps.setDouble(4, Math.floor(Math.random() * 1000 + 1))
      ps.setString(5, "goods_" + goodsId)
      ps.setString(6, "goodsImg_" + goodsId + ".jpg")
      ps.setInt(7, randInt(3))
      ps.executeUpdate()
    } catch {
      case e: Exception => e.printStackTrace()
    } finally {
      try {
        if (ps != null) ps.close()
      } catch {
        case e: Exception => e.printStackTrace()
      }
    }
  }

  /**
   * 插入一条访问日志（logs 表，任务24 用户行为指标用）。
   */
  def insertLogs(connection: Connection): Unit = {
    var ps: PreparedStatement = null

    val sql =
      """
        |INSERT INTO `logs` (
        |  `id`, `url`, `referer`, `type`, `guid`, `session_id`,
        |  `ip`, `track_time`, `province_id`, `platform`
        |) VALUES (
        |  ?,?,?,?,?,?,?,?,?,?
        |)
        |""".stripMargin

    try {
      ps = connection.prepareStatement(sql)
      ps.setString(1, getFixLengthString(17))
      ps.setString(2, urls(randInt(urls.size)))
      ps.setString(3, refers(randInt(refers.size)))
      ps.setString(4, types(randInt(types.size)).toString)
      ps.setString(5, guids(randInt(guids.size)))
      ps.setString(6, guids(randInt(guids.size)))
      ps.setString(7, randomIp())
      ps.setString(8, formater.format(new Date()))
      ps.setString(9, areaIds(randInt(areaIds.size)).toString)
      ps.setString(10, os(randInt(os.size)))
      ps.executeUpdate()
    } catch {
      case e: Exception => e.printStackTrace()
    } finally {
      try {
        if (ps != null) ps.close()
      } catch {
        case e: Exception => e.printStackTrace()
      }
    }
  }

  /**
   * 生成固定长度的随机数字串。
   *
   * 说明：指导书原实现用 `1 + random * 10^length` 再截取字符串，
   * 当随机值较小时会得到不足 length 位、甚至带科学计数法字母 "E" 的结果，
   * 这里改为逐位取随机数字，保证长度固定且只含数字。
   */
  def getFixLengthString(length: Int): String = {
    val rm = new Random()
    val sb = new StringBuilder
    for (_ <- 0 until length) {
      sb.append(rm.nextInt(10))
    }
    sb.toString()
  }

  /** 生成一个随机 IP。 */
  def randomIp(): String = {
    val r = new Random()
    (1 to 4).map(_ => r.nextInt(255).toString).mkString(".")
  }

  /** [0, n) 之间的随机整数。 */
  private def randInt(n: Int): Int = (Math.random() * n).toInt
}

package com.cn.tz16.warehouse.realtime.utils

import redis.clients.jedis.Jedis

import java.io.{File, FileInputStream}
import java.util.Properties
import scala.util.control.NonFatal

/**
 * @author: KING
 * @description:
 * @Date:Created in 2020-09-13 17:24
 */
object RedisUtil {
  /** 外部配置文件及环境变量的约定见 README.md。 */
  private def loadSettings(): Properties = {
    val explicitPath = Option(System.getProperty("redis.config.file")).filter(_.nonEmpty)
      .orElse(Option(System.getenv("REDIS_CONFIG_FILE")).filter(_.nonEmpty))
    val file = explicitPath.map(new File(_))
      .getOrElse(new File(System.getProperty("user.home"), ".shop_mvc/redis.properties"))
    val settings = new Properties()
    if (file.isFile) {
      val input = new FileInputStream(file)
      try settings.load(input) finally input.close()
    } else if (explicitPath.isDefined) {
      throw new IllegalArgumentException("Redis 配置文件不存在：" + file.getPath)
    }
    settings
  }

  def getJedis(): Jedis = {
    val settings = loadSettings()
    def setting(key: String, environmentName: String, defaultValue: String): String =
      Option(System.getenv(environmentName)).filter(_.nonEmpty)
        .orElse(Option(settings.getProperty(key))).getOrElse(defaultValue)

    val host = setting("host", "REDIS_HOST", "hadoop-13").trim
    val port = setting("port", "REDIS_PORT", "6379").trim.toInt
    val timeout = setting("timeout", "REDIS_TIMEOUT", "10000").trim.toInt
    val password = Option(System.getProperty("redis.password")).filter(_.nonEmpty)
      .getOrElse(setting("password", "REDIS_PASSWORD", ""))
    require(host.nonEmpty, "Redis host 不能为空")
    require(port > 0 && port <= 65535, "Redis port 必须在 1 到 65535 之间")
    require(timeout > 0, "Redis timeout 必须大于 0")
    require(password.nonEmpty, "请通过外部 Redis 配置文件、REDIS_PASSWORD 或 -Dredis.password 设置密码")

    val jedis = new Jedis(host, port, timeout)
    try {
      jedis.auth(password)
      jedis
    } catch {
      case NonFatal(error) =>
        try jedis.close() catch { case NonFatal(_) => () }
        throw error
    }
  }

  def main(args: Array[String]): Unit = {
    val jedis: Jedis = RedisUtil.getJedis()
    jedis.hset("test","111","2222")
    jedis.close()
  }
}

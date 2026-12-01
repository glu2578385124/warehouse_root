package com.cn.tz16.warehouse.realtime.utils

import redis.clients.jedis.Jedis

/**
 * Redis 连接工具。
 *
 * 集群加固后 Redis 开启了 requirepass，并绑定 127.0.0.1 与内网 IP。
 * 密码优先取 JVM 参数 -Dredis.password 或环境变量 REDIS_PASSWORD，
 * 未显式传入时使用当前环境的真实密码，保证作业可直接运行。
 *
 * @author: KING
 * @description:
 * @Date:Created in 2020-09-13 17:24
 */
object RedisUtil {

  private val host: String = "hadoop-13"
  private val port: Int = 6379

  private val password: String =
    Option(System.getProperty("redis.password"))
      .orElse(Option(System.getenv("REDIS_PASSWORD")))
      .getOrElse("6NI2Rx7TMgZJLLdcwoqjT8j-d86EkO35-NZIVZ6iX6ZQzM1ktXriPzRvDGj41bng")

  def getJedis(): Jedis = {
    val jedis: Jedis = new Jedis(host, port)
    if (password != null && password.nonEmpty) {
      jedis.auth(password)
    }
    jedis
  }

  def main(args: Array[String]): Unit = {
    val jedis: Jedis = RedisUtil.getJedis()
    jedis.hset("test", "111", "2222")
    jedis.close()
  }
}

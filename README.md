# warehouse_root

基于 MySQL、Canal、Kafka、Flink、Redis、HBase 和 Druid 的商城实时数仓实训项目。

## 1. 项目结构与数据链路

```text
warehouse_root/
├── pom.xml                         父工程：模块、版本、仓库与公共构建配置
├── shop_realtime/                   Scala 实时计算模块
│   ├── redis.properties.example    仓库外 Redis 配置的模板，不包含真实密码
│   └── src/main/
│       ├── java/.../utils/          Java 辅助工具
│       ├── scala/com/cn/tz16/warehouse/
│       │   ├── hbase/               HBase 连接配置
│       │   └── realtime/
│       │       ├── apps/            Flink 入口
│       │       ├── bean/            Canal、订单、列值及维度实体
│       │       ├── process/         指标、维度加载、宽表及 Druid 分支
│       │       └── utils/           配置、Redis、日期及造数工具
│       └── resources/              应用、日志及 Hadoop/HBase 配置
├── project/canal2kafka/             Java Canal 客户端与 Kafka 转发模块
└── docs/druid/dws_od-kafka-supervisor.json
```

```text
MySQL shop.orders      → Canal → ClusterCanalClient → Kafka canal_test
                                                      ↓ FlinkWideTest
                                                      ├→ OrderDruidProcess → Kafka dws_od → Druid
MySQL shop.order_goods → Canal → 同一 Kafka topic       └→ Redis 维度关联 → HBase dwd_order_detail

Kafka click_log → FlinkActionTask → Redis PV/UV/IP 指标（独立入口）
```

## 2. 环境与构建

使用 **JDK 8**。父 POM 管理 Scala 2.11.12、Flink 1.9.0、Kafka 客户端 2.2.1、Canal 客户端 1.1.2、Jedis 2.9.0，以及 CDH 6.3.0 的 Hadoop/HBase 依赖。

在项目根目录确认 `java -version`、`mvn -version` 均使用 JDK 8，然后执行：

```bash
mvn clean test
mvn package
```

`package` 也会执行测试，并生成包含依赖的 jar：

```text
shop_realtime/target/shop_realtime-1.0-SNAPSHOT.jar
project/canal2kafka/target/canal2kafka-1.0-SNAPSHOT.jar
```

首次构建需要访问 Maven Central 及父 POM 声明的仓库。只有依赖和插件均已缓存时才能使用 `mvn -o`。IDEA 导入根 `pom.xml`，修改 POM 后重新加载 Maven。

## 3. 配置位置

| 用途 | 配置位置 | 注意事项 |
| --- | --- | --- |
| Flink Kafka 输入/输出 | `shop_realtime/src/main/resources/application.conf` | broker、topic、offset 策略 |
| Canal destination/topic | `project/canal2kafka/src/main/resources/canal_client.properties` | `canal.destinations`、`kafka.topic`、`client.id` |
| Canal 转发 Kafka | `project/canal2kafka/src/main/resources/kafka-server-config.properties` | 实际生产者使用的 `bootstrap.servers` 与序列化配置 |
| Redis | 仓库外 `redis.properties` 或环境变量 | 地址、端口、超时、密码，见下一节 |
| HBase/ZooKeeper/HDFS | 实时模块 resources 中的 `hbase-site.xml`、`core-site.xml`、`hdfs-site.xml` | 与实际部署集群一致 |
| HBase 显式参数 | `shop_realtime/src/main/scala/com/cn/tz16/warehouse/hbase/HbaseConf.scala` | 代码设置的 quorum、2181 及 `/hbase` 会覆盖同名 XML 配置 |
| MySQL 维度加载 | `DimensionDataLoader.scala` | JDBC 地址、账号及密码仍在代码中配置 |
| MySQL 造数 | `DataGenerator.scala` | JDBC 参数、目标表结构仍在代码中配置 |
| Canal 调试入口 | `CanalTest.java` | Canal 地址、destination 和客户端认证参数 |
| Druid 摄取 | `docs/druid/dws_od-kafka-supervisor.json` | `dws_od` topic、broker、数据源及 `createTime` 时间字段 |

主机名及内网地址是实训环境示例，部署前需要逐项核对。修改 classpath 资源后重新编译/打包，已启动的 JVM 不会自动更新配置。修改 `application.conf` 不会改变两个 MySQL 工具类中的 JDBC 参数。

真实密码不要新增到 README、提交记录或日志中。Redis 密码使用外部配置；当前 MySQL 配置尚未统一外部化，部署前检查代码中的参数，避免把部署凭据写回仓库。

### 3.1 Redis 配置与认证

`RedisUtil.getJedis()` 在返回连接之前执行 `AUTH`，密码缺失会直接提示配置错误。

配置文件路径优先级：

1. JVM 参数 `-Dredis.config.file=外部文件路径`。
2. 环境变量 `REDIS_CONFIG_FILE`。
3. 当前 JVM 用户目录下 `.shop_mvc/redis.properties`。

将 [模板](shop_realtime/redis.properties.example) 复制到仓库外并填入实际值。Windows 本机调试使用：

```properties
host=127.0.0.1
port=16379
timeout=10000
password=<替换为实际Redis密码>
```

`timeout` 单位为毫秒。服务器内网运行时改为实际 Redis 内网地址及 6379 端口；模板中的内网地址也需要按部署环境替换。

非空环境变量 `REDIS_HOST`、`REDIS_PORT`、`REDIS_TIMEOUT`、`REDIS_PASSWORD` 覆盖文件中的对应键。密码还兼容 JVM 参数 `-Dredis.password`，优先级高于环境变量和文件；推荐权限受限的外部文件，避免密码出现在命令行中。显式指定了不存在的配置文件时会报错。

Linux 可将配置放在 `/etc/shop-realtime/redis.properties`，按实际运行用户设置所有者及 `600` 或适当的用户组只读权限。填好密码的文件不要放入源码仓库或 jar。

Windows IDEA 在运行配置的 **VM options** 中设置，而不是 Program arguments：

```text
-Dredis.config.file=C:\Users\<你的用户名>\.shop_mvc\redis.properties
```

省略时使用实际运行 JVM 的用户目录，不是项目目录。

### 3.2 Windows Redis SSH 隧道

在 Windows PowerShell 执行，先替换尖括号中的 SSH 用户和地址：

```bash
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -L 127.0.0.1:16379:127.0.0.1:6379 <SSH用户>@<hadoop-13的SSH地址>
```

保持隧道进程运行，Redis 配置使用 `127.0.0.1:16379`。若本地 16379 已被现有隧道占用，可以复用，但应先确认转发目标。SSH 认证与 Redis 密码是两回事，隧道连接后 Redis 仍需要 `AUTH`。

服务器任务不要使用调试电脑的本地隧道地址。真正分布式 Flink 部署时，每个 TaskManager 节点都必须能访问 Redis 并读取配置，可在 Flink 配置中设置：

```yaml
env.java.opts: -Dredis.config.file=/etc/shop-realtime/redis.properties
```

已有其他 JVM 参数时合并保留。只给提交客户端设置环境变量，不保证工作节点得到相同的值。

### 3.3 主机解析、防火墙及代理

| 服务 | 常用端口 | 需要确认 |
| --- | --- | --- |
| MySQL | 3306 | MySQL 握手、账号及来源 Host 授权 |
| Canal Server | 11111 | 客户端地址、destination、认证设置 |
| Kafka | 9092 | 所有分区 leader、消费组协调器的地址均可达 |
| ZooKeeper | 2181 | 全部 quorum 地址及 HBase znode |
| Redis | 内网 6379 / 本机隧道 16379 | 认证后可以读取维度 Hash |
| HBase RPC | 通常 Master 16000、RegionServer 16020 | 按实际监听及服务端公布的地址核对，不能仅检查 ZooKeeper |
| HDFS/Druid | 按集群配置 | 涉及相应链路时核对实际服务地址 |

Windows 与集群节点都需要正确解析 `hadoop-11/12/13`。Kafka `advertised.listeners` 和 HBase RegionServer 公布的地址也必须能从作业运行环境访问，能连接一个 bootstrap 地址不代表能查询位点或消费全部分区。

TCP 建连成功不等于协议正常，TUN 代理可能先接受本机连接。应进一步验证 Kafka 元数据、ZooKeeper 响应、Redis 认证后 PING 和 MySQL 握手。

实训环境使用过 `SHOP_IR_IN`、`SHOP_IR_OUT`、`SHOP_REDIS_IN` 自定义 iptables 链，`firewalld` 未运行仍可能拦截。检查规则顺序及命中计数，只按实际来源 IP 授权需要的端口；Redis 保持内网或 SSH 隧道访问。运行时规则可能在重启/规则重载后丢失，验证后同步到实际管理这些链的持久化配置。不要直接套用他人环境中的公网 IP 或规则序号。

## 4. 服务准备及启动顺序

1. **基础服务**：准备 MySQL、ZooKeeper、Kafka、Redis，以及本次链路需要的 HDFS/HBase；使用 Druid 时准备好对应服务。
2. **数据库与 binlog**：准备 `shop` 库及 `orders`、`order_goods`、`goods`、`goods_cats`、`shops`、`org` 等表。仓库不包含完整建库脚本，需对齐实训表结构。MySQL 要求 `log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`，Canal 数据库账号具备相应读取和复制权限。当前订单解析依赖完整列，MINIMAL 行镜像可能导致 UPDATE 消息缺列并使任务失败。
3. **Canal Server**：确认 `shop` 实例启动成功。服务器的 `conf/shop/instance.properties` 配置 Canal→MySQL；它与 Java 客户端→Canal 的认证不同。
4. **Kafka topic**：确认 `canal_test`、`dws_od` 存在；访问指标分支另需 `click_log`，不要依赖自动建 topic。
5. **Redis 维度**：完成外部配置，运行一次 `DimensionDataLoader`，加载四个维度 Hash。
6. **HBase 表**：确认 `dwd_order_detail` 已存在且有 `detail` 列族。当前写入代码不会自动建表。全新环境可在 HBase shell 执行 `create 'dwd_order_detail', 'detail'`；已有表先检查结构。
7. **Canal 客户端**：启动 `ClusterCanalClient`，检查 MySQL 变化能进入 `canal_test`。
8. **Flink 与 Druid**：启动 `FlinkWideTest`；使用 Druid 时，核对并提交 supervisor 配置，让其消费 `dws_od`。
9. **少量造数**：最后启动 `DataGenerator`，逐段检查 MySQL、Canal/Kafka、Flink、HBase 及 Druid 的结果。

四个维度 Hash：`shop:dim_goods`、`shop:dim_goods_cats`、`shop:dim_shops`、`shop:dim_org`。`DimensionDataLoader` 会写入它们；空维度或关联缺失不能仅靠重启 Flink 解决。

造数当前固定从商品 ID `100196、100153、100055、100058、100087` 中选择。启动前检查这些商品，以及其商品分类三级到一级、店铺、城市和大区组织关联，不能仅确认四个 Hash 非空。商品不在 Redis 中时，当前宽表代码会跳过该明细；后续维度关联缺失也可能引发异常。使用其他数据集时需要同步修改生成器的商品 ID 列表。

以下检查在 MySQL 的 `mysql>` 提示符下执行：

```sql
SHOW VARIABLES WHERE Variable_name IN ('log_bin', 'binlog_format', 'binlog_row_image');
SELECT goodsId, goodsCatId, shopId FROM shop.goods
WHERE goodsId IN (100196, 100153, 100055, 100058, 100087);
```

`ClusterCanalClient.main` 当前实际使用 `newSingleConnector` 直连 `hadoop-13:11111`，不是自动发现集群。`canal_client.properties` 中的 ZooKeeper 配置不会自动切换这个入口；其客户端认证参数当前为空，需要与 Canal Server 一致。

## 5. 程序入口与运行命令

| 入口 | 用途及影响 |
| --- | --- |
| `realtime.apps.FlinkTest` | 内存集合基础测试，不读取 Kafka |
| `realtime.apps.FlinkKafkaTest` | 消费并打印 `click_log` |
| `realtime.apps.FlinkActionTask` | Kafka→Redis PV/UV/IP 指标 |
| `realtime.apps.FlinkWideTest` | 消费 Canal 流，写 HBase 及 Kafka `dws_od` |
| `realtime.process.DimensionDataLoader` | MySQL→Redis，写入维度 Hash |
| `realtime.utils.DataGenerator` | 实际插入 MySQL 订单及明细，触发下游链路 |
| `canal.ClusterCanalClient` | Canal→Kafka 转发 |
| `canal.CanalTest` | Canal 调试，读取并确认消息，不作为正式 Kafka 转发入口 |

表中所有入口均以 `com.cn.tz16.warehouse.` 开头。`FlinkKafkaTest` 与 `FlinkActionTask` 当前使用同一个消费组名 `FlinkKafkaTest`，同时启动会共享分区；独立调试时需明确消费组及位点策略。

以下命令在完成配置的 **Linux 节点、项目根目录**运行；长期进程使用独立终端或进程管理器：

```bash
# 先加载维度，提前检查该类的 MySQL JDBC 配置
java -Dredis.config.file=/etc/shop-realtime/redis.properties -cp shop_realtime/target/shop_realtime-1.0-SNAPSHOT.jar com.cn.tz16.warehouse.realtime.process.DimensionDataLoader

# 启动 Canal→Kafka 转发
java -jar project/canal2kafka/target/canal2kafka-1.0-SNAPSHOT.jar

# 启动订单实时任务，jar 默认入口为 FlinkWideTest
java -Dredis.config.file=/etc/shop-realtime/redis.properties -jar shop_realtime/target/shop_realtime-1.0-SNAPSHOT.jar

# 另开终端少量造数；会真实写 MySQL
java -cp shop_realtime/target/shop_realtime-1.0-SNAPSHOT.jar com.cn.tz16.warehouse.realtime.utils.DataGenerator 3
```

`java -jar` 使用当前代码创建的本地 Flink 执行环境，不等同于向已有集群提交分布式作业。分布式部署需另外验证依赖打包、配置分发和提交参数。

`DataGenerator` 默认参数为 10000。当前循环从 1 开始，条件为 `count < maxCount`；参数 3 最多尝试插入 2 条订单，每条附带 2 条明细。部分 SQL 异常会被打印后继续执行，需核对实际表数据，不能仅凭退出码或“新增”日志判断成功。该生成器当前不生成 `click_log` topic 消息。

## 6. 常见故障与已知限制

| 现象 | 排查方向 |
| --- | --- |
| MySQL `Communications link failure`，未收到数据包 | 地址、监听、防火墙、TUN/公网路径；先确认握手，再查认证 |
| MySQL `Access denied` | 用户的来源 Host、密码和权限；区分两段 Canal 认证 |
| Kafka 分区 position 查询超时 | 所有 broker、分区 leader、消费组协调器可达性，不能只测 bootstrap TCP |
| ZooKeeper `CONNECTIONLOSS` | quorum 地址、防火墙、服务状态及 `/hbase` |
| Redis `Read timed out` | 隧道、host/port、服务监听及两层 iptables 过滤 |
| Redis `NOAUTH` / `invalid password` | 密码与配置优先级，保持认证开启 |
| Windows `winutils.exe` / `HADOOP_HOME` 警告 | 优先使用匹配集群依赖的 Linux 环境；Windows 调试需匹配版本的 Hadoop 本地组件和有效目录，不能只填一个不存在的路径 |
| Kafka serializer/deserializer 或未知配置项警告 | `FlinkWideTest` 当前共用消费者/生产者 Properties；后续应拆分并使用 Flink 序列化 Schema |
| `AT_LEAST_ONCE ... checkpointing is not enabled ... NONE` | 当前入口未开启 checkpoint，不能承诺至少一次或端到端恰好一次；调整语义需同时验证状态存储、恢复和各 sink 行为 |
| 主机名、`log.file`、算子名截断警告 | 与最终退出异常分开判断，保留完整 `Caused by` |

`auto.offset.reset=earliest` 仅在没有有效已提交位点等情况下生效，不保证每次从头消费。重启、改变消费组或重置位点可能重放数据，应核对消费位点和下游写入结果。

## 7. 验证范围

截至 2026-12-07，Redis 认证测试已完成修复前失败、修复后通过的验证，根工程 `mvn test` 及包含测试的 `mvn package` 均通过（当前共 1 项自动化测试），两个模块的包含依赖 jar 已生成。已通过本机 SSH 隧道验证实际 Redis AUTH、PING 和四个维度 Hash 的只读访问。

Kafka 元数据和 ZooKeeper 健康响应已单独检测，但不代表完整端到端链路已验证。仍需按启动顺序使用少量数据确认 HBase 写入、Kafka `dws_od` 输出及 Druid 摄取。旧服务器兼容包/脚本不等同于当前源码产物，部署时使用本次重新打包的 jar。

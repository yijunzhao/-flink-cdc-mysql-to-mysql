# FlinkPureJob

基于 `Flink 1.20.3` 和 `Java 17` 的 MySQL 实时同步任务示例，用于将 `MySQL 5.7` 源库中的多张表以“全量快照 + 增量 CDC”方式同步到 `MySQL 8.0` 目标库。

## 1. 项目简介

本项目用于解决以下场景：

- 源端为 `MySQL 5.7`，目标端为 `MySQL 8.0`
- 需要把多张业务表持续同步到目标库
- 既要同步历史存量数据，也要同步后续新增、更新、删除数据
- 希望支持按表过滤、按字段过滤、表名映射、断点续传
- 希望作业能直接提交到 `Flink 1.20.3` 集群运行

本项目当前采用的技术方案如下：

- 通过 `mysql-cdc` 读取源库 Binlog，支持先做快照再持续读取增量
- 启动时自动读取源库 `information_schema` 元数据
- 根据配置动态生成 Flink 源表、目标表和同步 SQL
- 通过 `jdbc` sink 将数据写入目标 MySQL
- 启用 Flink Checkpoint，用于失败恢复和断点续传

## 2. 功能特性

- 支持多表同步
- 支持全量 + 增量一体同步
- 支持表白名单与黑名单
- 支持源表到目标表的同名或异名映射
- 支持跨目标库映射
- 支持按表配置字段白名单和黑名单
- 支持自动创建目标库和目标表
- 支持 Flink Checkpoint 断点恢复
- 支持按表自动分配 `server-id`

## 3. 项目结构

- 主作业入口：`src/main/java/com/rongzer/flink/job/MysqlToMysqlCdcJob.java`
- 配置类：`src/main/java/com/rongzer/flink/job/config/SyncJobConfig.java`
- 元数据加载：`src/main/java/com/rongzer/flink/job/meta/MysqlSchemaLoader.java`
- 表定义：`src/main/java/com/rongzer/flink/job/meta/TableDefinition.java`
- 字段定义：`src/main/java/com/rongzer/flink/job/meta/ColumnDefinition.java`
- 类型映射：`src/main/java/com/rongzer/flink/job/meta/FlinkTypeMapper.java`
- 默认配置：`src/main/resources/application.properties`

## 4. 运行原理

作业启动后，整体执行流程如下：

1. 读取配置文件
2. 连接源库，查询 `information_schema` 获取待同步表、字段、主键等元数据
3. 根据 `sync.include-tables` 和 `sync.exclude-tables` 过滤源表
4. 根据 `sync.columns.include.<table>` 和 `sync.columns.exclude.<table>` 过滤字段
5. 根据 `sync.table-mappings` 解析目标库表映射关系
6. 自动创建目标数据库和目标表
7. 为每张表动态创建 Flink CDC 源表和 JDBC 目标表
8. 生成 `INSERT INTO sink SELECT ... FROM source` SQL
9. 通过 `StatementSet.execute()` 一次性提交整个同步作业

## 5. 环境要求

### 5.1 JDK

- `JDK 17`

### 5.2 Maven

- 建议 `Maven 3.8+`

### 5.3 Flink 集群

- `Flink 1.20.3`

### 5.4 数据库版本

- 源库：`MySQL 5.7`
- 目标库：`MySQL 8.0`

## 6. MySQL 前置要求

### 6.1 源库 Binlog 配置

源库必须开启 Binlog，并建议至少配置以下参数：

```sql
log_bin=mysql-bin
binlog_format=ROW
binlog_row_image=FULL
server_id=1
expire_logs_days=7
```

说明：

- `binlog_format=ROW` 是 CDC 正确捕获变更的关键配置
- `binlog_row_image=FULL` 可以避免更新和删除事件字段不完整
- `server_id` 不能与其他复制客户端冲突

### 6.2 源库账号权限

CDC 账号建议具备以下权限：

```sql
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink'@'%';
FLUSH PRIVILEGES;
```

### 6.3 目标库账号权限

目标库账号至少需要具备以下权限：

- 建库权限
- 建表权限
- `INSERT`
- `UPDATE`
- `DELETE`
- `SELECT`

如果你关闭了自动建库建表，也至少需要保证目标表已提前创建好。

## 7. 配置文件说明

默认配置文件为：

`src/main/resources/application.properties`

生产环境更推荐使用外部配置文件，并通过 `--config` 指定。

### 7.1 完整配置示例

```properties
source.host=127.0.0.1
source.port=3306
source.username=root
source.password=123456
source.database=source_db

sink.host=127.0.0.1
sink.port=3306
sink.username=root
sink.password=123456
sink.database=target_db

sync.include-tables=orders|users
sync.exclude-tables=^$
sync.startup-mode=initial
sync.server-id-range=5401-5404
sync.server-time-zone=Asia/Shanghai
sync.parallelism=1
sync.auto-create-tables=true

sync.table-mappings=orders=ods.orders_rt,users=dim_users
sync.columns.include.orders=id,order_no,amount,status,created_at,updated_at
sync.columns.exclude.orders=remark
sync.columns.include.users=id,username,email,status,created_at,updated_at
sync.columns.rename.orders=order_no:order_code,amount:pay_amount
sync.columns.rename.users=username:user_name
sync.columns.transform.users.email=REGEXP_REPLACE(${col}, '(^.).*(@.*$)', '$1****$2')
sync.columns.transform.users.mobile=CONCAT(SUBSTRING(${col},1,3),'****',SUBSTRING(${col},8,4))
sync.rows.filter.orders=deleted = 0 AND status IN ('PAID','DONE')
sync.rows.filter.users=status = 1

sink.buffer-flush.max-rows=1000
sink.buffer-flush.interval=1s
sink.max-retries=3

checkpoint.enabled=true
checkpoint.interval=30s
checkpoint.timeout=10min
checkpoint.min-pause=5s
checkpoint.max-concurrent=1
checkpoint.externalized.retained=true
checkpoint.tolerable-failures=3
checkpoint.storage=file:///tmp/flink-checkpoints/mysql-sync

preview.enabled=true
preview.stdout=true
preview.output-file=
preview.only=false
```

## 8. 配置项逐条说明

### 8.1 源库连接配置

- `source.host`
  - 源端 MySQL 主机地址
- `source.port`
  - 源端 MySQL 端口，默认一般为 `3306`
- `source.username`
  - 源端 MySQL 用户名
- `source.password`
  - 源端 MySQL 密码
- `source.database`
  - 需要同步的源数据库名

### 8.2 目标库连接配置

- `sink.host`
  - 目标端 MySQL 主机地址
- `sink.port`
  - 目标端 MySQL 端口
- `sink.username`
  - 目标端 MySQL 用户名
- `sink.password`
  - 目标端 MySQL 密码
- `sink.database`
  - 默认目标数据库名
  - 如果 `sync.table-mappings` 中配置了 `目标库.目标表`，则对应表会写入映射后的目标库

### 8.3 同步范围配置

- `sync.include-tables`
  - 表白名单正则
  - 只有匹配该正则的表才会参与同步
  - 示例：`orders|users|customer_.*`

- `sync.exclude-tables`
  - 表黑名单正则
  - 匹配该正则的表会被排除
  - 如果不需要排除，通常写为 `^$`

- `sync.startup-mode`
  - CDC 启动模式
  - 常见值：
    - `initial`：先全量快照，再接增量
    - `latest-offset`：只从最新 Binlog 位点开始，不做历史快照
  - 常见生产场景一般使用 `initial`

- `sync.server-id-range`
  - CDC 使用的 MySQL 复制客户端 `server-id` 或范围
  - 单值示例：`5401`
  - 范围示例：`5401-5404`
  - 本项目会按表自动偏移，避免多表监听时发生冲突

- `sync.server-time-zone`
  - 统一时区配置
  - 建议与 MySQL 服务端和 Flink 集群时区保持一致
  - 中国区常用值：`Asia/Shanghai`

- `sync.parallelism`
  - 作业默认并行度
  - 建议根据表数量、机器资源和目标库承载能力调整

- `sync.auto-create-tables`
  - 是否自动创建目标表
  - `true`：作业启动时自动建库建表
  - `false`：要求目标表提前存在

### 8.4 表映射配置

- `sync.table-mappings`
  - 配置源表到目标表的映射关系
  - 格式为 `源表=目标表` 或 `源表=目标库.目标表`
  - 多组映射用英文逗号分隔

示例 1：同库异名表

```properties
sync.table-mappings=users=dim_users
```

表示：

- 源表 `users`
- 写入默认目标库中的 `dim_users`

示例 2：跨库映射

```properties
sync.table-mappings=orders=ods.orders_rt
```

表示：

- 源表 `orders`
- 写入目标库 `ods`
- 目标表名为 `orders_rt`

### 8.5 字段过滤配置

- `sync.columns.include.<表名>`
  - 字段白名单
  - 只有列出的字段会参与同步

- `sync.columns.exclude.<表名>`
  - 字段黑名单
  - 会从最终字段结果中剔除指定字段

字段过滤规则如下：

1. 如果未配置 `include`，默认保留全部字段
2. 如果配置了 `include`，则只保留白名单中的字段
3. `exclude` 总是在最后执行
4. 主键列不能被过滤掉，否则作业会启动失败

示例：

```properties
sync.columns.include.orders=id,order_no,amount,status,created_at,updated_at
sync.columns.exclude.orders=remark
```

### 8.6 Sink 写入配置

- `sink.buffer-flush.max-rows`
  - JDBC sink 单批次最大写入行数
  - 值越大，吞吐通常越高，但单次提交更重

- `sink.buffer-flush.interval`
  - JDBC sink 定时刷新间隔
  - 示例：`1s`

- `sink.max-retries`
  - JDBC sink 写入失败时的最大重试次数

### 8.7 字段重命名映射

- `sync.columns.rename.<表名>`
  - 按表配置字段重命名
  - 格式为 `源字段:目标字段`
  - 多组映射使用英文逗号分隔

示例：

```properties
sync.columns.rename.orders=order_no:order_code,amount:pay_amount
sync.columns.rename.users=username:user_name
```

说明：

1. 字段重命名只影响目标表字段名和写入列名
2. 源端 CDC 读取仍然使用原始字段名
3. 如果多个源字段映射为同一个目标字段，作业会启动失败

### 8.8 字段值转换 / 脱敏配置

- `sync.columns.transform.<表名>.<字段名>`
  - 按表按字段配置 Flink SQL 表达式
  - 表达式会在 `SELECT` 投影阶段执行
  - 支持使用 `${col}` 占位符引用当前字段

示例 1：手机号脱敏

```properties
sync.columns.transform.users.mobile=CONCAT(SUBSTRING(${col},1,3),'****',SUBSTRING(${col},8,4))
```

示例 2：邮箱脱敏

```properties
sync.columns.transform.users.email=REGEXP_REPLACE(${col}, '(^.).*(@.*$)', '$1****$2')
```

说明：

1. 转换表达式需要符合 Flink SQL 语法
2. `${col}` 会自动替换为当前源字段引用
3. 适合做脱敏、格式转换、字符串拼接、数值修正等处理
4. 建议让表达式结果类型与目标字段类型保持兼容
5. 主键字段如需做转换，请先确认不会破坏目标端 upsert 语义

### 8.9 字段值过滤配置

- `sync.rows.filter.<表名>`
  - 按表配置行级过滤表达式
  - 表达式会追加到同步 SQL 的 `WHERE` 子句后面
  - 适用于基于字段值控制同步范围，例如逻辑删除过滤、状态过滤、租户过滤、测试数据过滤

示例 1：过滤逻辑删除和状态

```properties
sync.rows.filter.orders=deleted = 0 AND status IN ('PAID','DONE')
```

表示仅同步：

- `deleted = 0`
- 且 `status` 属于 `PAID`、`DONE` 的订单

示例 2：只同步启用用户

```properties
sync.rows.filter.users=status = 1
```

表示仅同步 `status = 1` 的用户数据。

使用说明：

1. 表达式语法需要符合 Flink SQL 的 `WHERE` 条件语法
2. 表达式中的字段名必须是当前表实际存在且未被字段过滤掉的字段
3. 如果某个字段已经被 `sync.columns.include.<表名>` 排除，则不能再在 `sync.rows.filter.<表名>` 中引用它
4. 该过滤会影响全量快照和增量同步的最终输出结果
5. 如果过滤条件写错，通常会在作业启动时 SQL 校验阶段报错

### 8.10 Checkpoint 配置

- `checkpoint.enabled`
  - 是否启用 Checkpoint
  - 生产环境建议开启

- `checkpoint.interval`
  - Checkpoint 周期
  - 示例：`30s`

- `checkpoint.timeout`
  - 单次 Checkpoint 超时时间
  - 示例：`10min`

- `checkpoint.min-pause`
  - 两次 Checkpoint 之间的最小间隔
  - 防止 Checkpoint 过于频繁

- `checkpoint.max-concurrent`
  - 最大并发 Checkpoint 数
  - 通常设置为 `1`

- `checkpoint.externalized.retained`
  - 作业取消时是否保留外部化 Checkpoint
  - `true`：保留，便于后续恢复
  - `false`：删除

- `checkpoint.tolerable-failures`
  - 可容忍的 Checkpoint 失败次数

- `checkpoint.storage`
  - Checkpoint 存储路径
  - 生产环境建议配置为持久化共享存储，例如：
    - `hdfs://namenode:8020/flink/checkpoints/mysql-sync`
    - `s3://bucket/flink/checkpoints/mysql-sync`
    - 共享 NAS 文件目录

### 8.11 同步计划预览配置

- `preview.enabled`
  - 是否启用同步计划预览
- `preview.stdout`
  - 是否将最终同步计划打印到控制台
- `preview.output-file`
  - 是否导出到文件，例如 `logs/sync-plan.txt`
- `preview.only`
  - 是否只做预览而不真正提交作业

建议：

1. 上线前先开启 `preview.only=true` 做一次核对
2. 预览确认无误后，再改回 `preview.only=false`
3. 如果需要留档，可以同时配置 `preview.output-file`

## 9. 打包步骤

在项目根目录执行：

```bash
mvn clean package -DskipTests
```

打包完成后，常用产物如下：

- 可提交 Jar：`target/FlinkPureJob-1.0-SNAPSHOT.jar`
- Shaded Jar：`target/FlinkPureJob-1.0-SNAPSHOT-shaded.jar`

## 10. 部署步骤

### 10.1 准备 Flink 集群

确认 Flink 集群版本为 `1.20.3`，并保证：

- JobManager / TaskManager 正常运行
- 集群机器可以访问源库和目标库
- 集群节点有权限访问 `checkpoint.storage` 对应路径

### 10.2 准备外部配置文件

建议在 Flink 集群服务器上创建配置文件，例如：

`/opt/flink/conf/mysql-sync.properties`

然后把实际生产配置写入该文件。

### 10.3 上传作业 Jar

将打包后的 Jar 上传到 Flink 集群可访问的位置，例如：

`/opt/flink/jobs/FlinkPureJob-1.0-SNAPSHOT.jar`

### 10.4 提交作业

示例命令如下：

```bash
flink run -d \
  -c com.rongzer.flink.job.MysqlToMysqlCdcJob \
  /opt/flink/jobs/FlinkPureJob-1.0-SNAPSHOT.jar \
  --config=/opt/flink/conf/mysql-sync.properties
```

参数说明：

- `-d`
  - 表示 detached 模式，提交后命令立即返回
- `-c`
  - 指定主类
- `--config`
  - 指定外部配置文件路径

### 10.5 仅预览不提交

如果你想先看最终同步计划而不真正运行作业，可以配置：

```properties
preview.enabled=true
preview.stdout=true
preview.output-file=/opt/flink/logs/sync-plan.txt
preview.only=true
```

然后照常执行提交命令。作业会在启动阶段输出最终同步计划并立即退出，不会真正提交 CDC 同步任务。

## 11. 恢复与重启说明

如果已经启用 Checkpoint，并且集群配置了可持久化的状态存储，则通常可以通过以下方式实现恢复：

- 作业异常失败后，由 Flink 重启策略自动恢复
- 作业取消后，可以从保留的 Checkpoint 或 Savepoint 重新启动

说明：

- 本项目代码中已经启用了 Flink Checkpoint 相关参数
- 真正的高可用恢复能力，还依赖 Flink 集群的状态后端和高可用配置
- 生产环境建议同时启用：
  - 持久化 Checkpoint
  - Flink HA
  - 合理的重启策略

## 12. 典型配置示例

### 12.1 同步两张表到默认目标库

```properties
sync.include-tables=orders|users
sync.exclude-tables=^$
sync.table-mappings=
```

表示：

- `orders -> target_db.orders`
- `users -> target_db.users`

### 12.2 同步到异名表

```properties
sync.include-tables=users
sync.table-mappings=users=dim_users
```

表示：

- `source_db.users -> target_db.dim_users`

### 12.3 同步到不同目标库

```properties
sync.include-tables=orders|users
sync.table-mappings=orders=ods.orders_rt,users=dim.user_snapshot
```

表示：

- `source_db.orders -> ods.orders_rt`
- `source_db.users -> dim.user_snapshot`

### 12.4 同步部分字段

```properties
sync.include-tables=orders
sync.columns.include.orders=id,order_no,amount,status,created_at,updated_at
sync.columns.exclude.orders=remark
```

### 12.5 字段重命名 + 脱敏

```properties
sync.include-tables=users
sync.columns.include.users=id,username,email,mobile,status,created_at,updated_at
sync.columns.rename.users=username:user_name
sync.columns.transform.users.email=REGEXP_REPLACE(${col}, '(^.).*(@.*$)', '$1****$2')
sync.columns.transform.users.mobile=CONCAT(SUBSTRING(${col},1,3),'****',SUBSTRING(${col},8,4))
```

表示：

- `username` 重命名为 `user_name`
- `email` 写入前按表达式脱敏
- `mobile` 写入前按表达式脱敏

### 12.6 基于字段值过滤订单数据

```properties
sync.include-tables=orders
sync.columns.include.orders=id,order_no,amount,status,deleted,created_at,updated_at
sync.rows.filter.orders=deleted = 0 AND status IN ('PAID','DONE')
```

表示：

- 只同步 `orders` 表
- 只同步 `deleted = 0`
- 且 `status` 为 `PAID` 或 `DONE` 的记录

## 13. 常见故障排查

### 13.1 作业启动失败：未匹配到需要同步的表

常见原因：

- `source.database` 配错
- `sync.include-tables` 正则没有匹配到表
- `sync.exclude-tables` 把目标表都排除了

排查建议：

- 先确认源库中实际存在这些表
- 用最宽松配置测试，例如：

```properties
sync.include-tables=.*
sync.exclude-tables=^$
```

### 13.2 作业启动失败：表缺少主键

原因：

- JDBC sink 的 upsert 语义依赖主键
- 源表本身没有主键
- 字段过滤后把主键字段排除了

排查建议：

- 检查源表是否有主键
- 检查 `sync.columns.include.<table>` 是否包含主键字段
- 检查 `sync.columns.exclude.<table>` 是否误排除了主键

### 13.3 作业启动失败：字段值过滤表达式报错

常见原因：

- `sync.rows.filter.<table>` 语法不符合 Flink SQL
- 过滤表达式中引用了不存在的字段
- 过滤表达式引用的字段已被字段白名单/黑名单排除

排查建议：

- 先从简单表达式开始测试，例如：

```properties
sync.rows.filter.orders=deleted = 0
```

- 确认表达式中的字段名与实际同步字段完全一致
- 确认表达式中的字符串常量使用单引号
- 如果用了 `IN (...)`、`AND`、`OR`，注意括号和引号是否完整

### 13.4 作业启动失败：字段重命名或转换配置报错

常见原因：

- `sync.columns.rename.<表名>` 配置格式不正确
- 多个源字段映射到了同一个目标字段
- `sync.columns.transform.<表名>.<字段名>` 不符合 Flink SQL 语法
- 转换表达式引用了不存在的字段

排查建议：

- 重命名配置必须为 `源字段:目标字段`
- 转换表达式建议从简单语句开始验证，例如：

```properties
sync.columns.transform.users.mobile=${col}
```

- 再逐步替换为脱敏或复杂表达式
- 如果目标表写入报类型错误，请检查表达式结果类型是否与目标字段兼容

### 13.5 作业启动失败：无法连接 MySQL

常见原因：

- `host`、`port`、`username`、`password` 配置错误
- Flink 集群网络无法访问数据库
- 数据库防火墙或安全组限制

排查建议：

- 在 Flink 服务器上直接测试数据库连接
- 确认数据库白名单已开放
- 确认账号权限正确

### 13.6 CDC 启动失败：Binlog 配置不正确

常见原因：

- 源库未开启 `log_bin`
- `binlog_format` 不是 `ROW`
- 权限缺少 `REPLICATION SLAVE` 或 `REPLICATION CLIENT`

排查建议：

- 登录 MySQL 执行 `show variables like 'log_bin';`
- 检查 `binlog_format`
- 检查账号权限

### 13.7 Checkpoint 一直失败

常见原因：

- `checkpoint.storage` 路径不可写
- 存储路径无法被所有 TaskManager 访问
- Checkpoint 周期太短，系统持续反压

排查建议：

- 检查路径权限
- 确认共享存储可用
- 适当增大：
  - `checkpoint.interval`
  - `checkpoint.timeout`
  - `checkpoint.min-pause`

### 13.8 目标表写入慢或积压

常见原因：

- 目标库写入能力不足
- `sink.buffer-flush.max-rows` 太小
- 作业并行度过高或过低

排查建议：

- 观察目标库 CPU、IO、锁等待
- 适当调大 `sink.buffer-flush.max-rows`
- 调整 `sync.parallelism`
- 确认目标表索引设计是否合理

### 13.9 时间字段出现时区偏差

常见原因：

- MySQL 服务端时区与 Flink 作业时区不一致
- `sync.server-time-zone` 配置错误

排查建议：

- 统一 MySQL、Flink、操作系统时区
- 中国区优先使用 `Asia/Shanghai`

### 13.10 作业恢复后出现重复或进度异常

常见原因：

- Checkpoint 未真正落到持久化存储
- 集群层面没有正确恢复状态
- 误用了新的空状态重新启动作业

排查建议：

- 检查 Checkpoint 目录中是否有真实状态文件
- 确认 Flink Web UI 中 Checkpoint 状态正常
- 从保留的 Checkpoint 或 Savepoint 恢复，而不是直接无状态重启

## 14. 当前限制

- 当前版本聚焦常见 MySQL 字段类型，`geometry` 等特殊类型暂未支持
- 当前版本支持表映射和字段过滤，但暂未支持源表 DDL 自动演进
- 当前版本已支持字段重命名映射和字段值转换 / 脱敏
- 当前版本默认按原字段类型创建目标字段，复杂类型转换场景需要自行评估兼容性
- 当前版本依赖目标端主键语义，不适合无主键表直接同步

## 15. 后续可扩展方向

如果后续继续增强，建议优先扩展以下能力：

- 多源库同步
- 字段重命名映射
- 源表 DDL 自动演进
- 更细粒度的异常重试与告警
- 目标端批量写入优化
- Savepoint 运维脚本

## 16. 提交命令速查

### 打包

```bash
mvn clean package -DskipTests
```

### 提交

```bash
flink run -d -c com.rongzer.flink.job.MysqlToMysqlCdcJob target/FlinkPureJob-1.0-SNAPSHOT.jar --config=/opt/flink/conf/mysql-sync.properties
```

## 17. 第六版预览增强说明

第六版在“同步计划预览”能力上继续增强，目标是把上线前核对这件事做得更标准化、更容易留档。

### 17.1 新增能力概览

- 支持 `Text / JSON / Markdown` 三种预览格式
- 支持同时导出多种格式，例如一次性导出 `json,markdown`
- 支持把预览作为独立 CLI 子命令执行，不必真正提交 Flink 作业
- 支持控制台格式与文件导出格式分离

### 17.2 新增配置项说明

- `preview.stdout-format`
  - 控制台输出格式
  - 可选值：`text`、`json`、`markdown`
  - 默认值：`text`

- `preview.export-formats`
  - 文件导出格式列表，多个值使用英文逗号分隔
  - 可选值：`text`、`json`、`markdown`
  - 默认值：`text`

- `preview.output-file`
  - 导出文件路径
  - 当 `preview.export-formats` 只有一个值时，保持旧版本语义，直接使用该路径输出
  - 当 `preview.export-formats` 有多个值时，系统会把它视为“基础路径”，自动追加扩展名
  - 例如：
    - `preview.output-file=/opt/flink/logs/sync-plan`
    - `preview.export-formats=json,markdown`
    - 最终导出：
      - `/opt/flink/logs/sync-plan.json`
      - `/opt/flink/logs/sync-plan.md`

### 17.3 推荐配置示例

#### 示例一：启动作业前在控制台输出 Markdown，同时导出 JSON 和 Markdown

```properties
preview.enabled=true
preview.stdout=true
preview.stdout-format=markdown
preview.export-formats=json,markdown
preview.output-file=/opt/flink/logs/sync-plan
preview.only=false
```

#### 示例二：只做计划核对，不提交作业

```properties
preview.enabled=true
preview.stdout=true
preview.stdout-format=text
preview.export-formats=json,markdown
preview.output-file=/opt/flink/logs/sync-plan
preview.only=true
```

### 17.4 CLI 子命令用法

现在可以把同步计划预览独立出来，作为一个单独命令执行：

```bash
java -jar target/FlinkPureJob-1.0-SNAPSHOT-shaded.jar preview-plan --config=/opt/flink/conf/mysql-sync.properties
```

也可以显式指定导出格式和输出位置：

```bash
java -jar target/FlinkPureJob-1.0-SNAPSHOT-shaded.jar \
  preview-plan \
  --config=/opt/flink/conf/mysql-sync.properties \
  --stdout=true \
  --stdout-format=markdown \
  --export-formats=json,markdown \
  --output=/opt/flink/logs/sync-plan
```

### 17.5 CLI 参数逐条说明

- `preview-plan`
  - 计划预览子命令
  - 只构建同步计划并导出，不提交 Flink 作业

- `--config=/path/to/mysql-sync.properties`
  - 指定外部配置文件

- `--stdout=true|false`
  - 是否输出到控制台

- `--stdout-format=text|json|markdown`
  - 指定控制台输出格式

- `--export-formats=text|json|markdown[,more...]`
  - 指定文件导出格式列表

- `--output=/path/base-name`
  - 指定导出路径或导出基础路径

- `--format=...`
  - 便捷参数
  - 例如 `--format=json` 等价于把控制台格式和导出格式都设置为 `json`
  - 例如 `--format=json,markdown` 时，控制台默认使用第一个格式 `json`，文件同时导出两种格式

### 17.6 典型使用场景

#### 场景一：上线前核对字段映射

先执行：

```bash
java -jar target/FlinkPureJob-1.0-SNAPSHOT-shaded.jar preview-plan --config=/opt/flink/conf/mysql-sync.properties --stdout-format=markdown
```

重点核对：

- 源表和目标表是否映射正确
- 目标库名是否正确
- 字段重命名结果是否符合预期
- 脱敏/转换表达式是否正确引用 `${col}`
- 行过滤条件是否误伤业务数据

#### 场景二：把同步计划作为上线附件归档

```bash
java -jar target/FlinkPureJob-1.0-SNAPSHOT-shaded.jar \
  preview-plan \
  --config=/opt/flink/conf/mysql-sync.properties \
  --stdout=false \
  --export-formats=json,markdown \
  --output=/opt/flink/release-artifacts/mysql-sync-plan
```

执行后可得到：

- `/opt/flink/release-artifacts/mysql-sync-plan.json`
- `/opt/flink/release-artifacts/mysql-sync-plan.md`

这样可以分别用于：

- `json`：接入审批系统、自动化校验、留档比对
- `md`：交给测试、实施、运维人员人工核对

### 17.7 预览输出内容说明

每张表的预览信息至少包含：

- 源库名、源表名
- 目标库名、目标表名
- 行过滤条件
- 每个字段的：
  - 源字段名
  - 目标字段名
  - 是否主键
  - 是否可空
  - 目标字段类型
  - 转换/脱敏表达式

### 17.8 常见问题补充

#### 1）为什么我配置了 `preview.export-formats=json,markdown`，只看到一个文件？

请检查：

- 是否同时配置了 `preview.output-file`
- 输出目录是否有写权限
- 实际启动参数是否覆盖了配置项

#### 2）为什么 CLI 子命令没有真正提交 Flink 作业？

这是设计行为。`preview-plan` 的职责就是只做同步计划构建和导出，方便在上线前离线核对。

#### 3）为什么控制台格式和文件格式不一致？

这是为了兼顾两类使用场景：

- 控制台适合快速浏览，常用 `text` 或 `markdown`
- 文件适合留档和机器处理，常用 `json` 或 `markdown`

## 18. Cygwin64 提交脚本

为了方便在 Windows + `C:\cygwin64` 环境下提交 Flink 作业，项目补充了一套可直接复用的 `sh` 脚本，覆盖两类场景：

- 本地 Flink 部署后，由当前机器直接提交到本机集群
- 远程 Flink 集群部署，由当前机器作为客户端提交到远程 JobManager

### 18.1 脚本目录

- 公共函数：`scripts/cygwin/common.sh`
- 本地提交：`scripts/cygwin/submit-local.sh`
- 远程提交：`scripts/cygwin/submit-remote.sh`
- 本地配置示例：`scripts/cygwin/flink-local.env.example`
- 远程配置示例：`scripts/cygwin/flink-remote.env.example`

### 18.2 目录设计说明

这套脚本做了几件事情：

- 把公共校验、日志、参数拼装逻辑抽到 `common.sh`
- 本地与远程场景分别保留独立入口，避免把脚本参数做得过于复杂
- 兼容当前项目的 `--config=...` 运行方式
- 兼容当前第六版新增的 `preview-plan` 子命令
- 支持 `savepoint` 恢复参数

### 18.3 本地 Flink 部署场景

#### 第一步：复制配置模板

```bash
cp scripts/cygwin/flink-local.env scripts/cygwin/flink-local.env
```

#### 第二步：修改关键变量

重点确认以下字段：

- `LOCAL_FLINK_HOME`
  - 本机 Flink 安装目录
  - 例如：`/cygdrive/d/flink/flink-1.20.3`

- `LOCAL_JOBMANAGER`
  - 本地 JobManager 地址
  - 通常为：`localhost:8081`

- `JOB_JAR`
  - 项目打包后的 Jar 路径

- `FLINK_CONFIG_FILE`
  - 业务配置文件路径

#### 第三步：执行提交

```bash
bash scripts/cygwin/submit-local.sh scripts/cygwin/flink-local.env
```

#### 可选：自动启动本地集群

如果你希望在提交前自动执行 `start-cluster.sh`，可在 `flink-local.env` 中设置：

```bash
AUTO_START_LOCAL_CLUSTER="true"
```

### 18.4 远程 Flink 集群场景

#### 第一步：复制配置模板

```bash
cp scripts/cygwin/flink-remote.env.example scripts/cygwin/flink-remote.env
```

#### 第二步：修改关键变量

重点确认以下字段：

- `REMOTE_FLINK_BIN`
  - 当前提交机上可执行的 `flink` CLI 路径

- `REMOTE_JOBMANAGER`
  - 远程 JobManager REST 地址
  - 例如：`192.168.1.100:8081`

- `JOB_JAR`
  - 当前机器可访问的 Jar 路径

- `FLINK_CONFIG_FILE`
  - 当前机器可访问的业务配置文件路径

#### 第三步：执行提交

```bash
bash scripts/cygwin/submit-remote.sh scripts/cygwin/flink-remote.env
```

### 18.5 预览模式

如果只想导出同步计划、不真正提交作业，可以给脚本增加第二个参数 `preview`：

#### 本地预览

```bash
bash scripts/cygwin/submit-local.sh scripts/cygwin/flink-local.env preview
```

#### 远程预览

```bash
bash scripts/cygwin/submit-remote.sh scripts/cygwin/flink-remote.env preview
```

预览模式下，脚本会自动调用：

- `preview-plan`
- `--stdout-format`
- `--export-formats`
- `--output`

这些参数都可以在对应的 `.env` 文件里配置。

### 18.6 Savepoint 恢复

如果需要从历史状态恢复，可以在 `.env` 中配置：

```bash
SAVEPOINT_PATH="hdfs://namenode:8020/flink/savepoints/savepoint-xxx"
ALLOW_NON_RESTORED_STATE="false"
```

脚本会自动拼装为 Flink CLI 参数：

- `-s <savepoint-path>`
- 可选 `-n`

### 18.7 主要配置项说明

#### 通用项

- `CYGWIN_HOME`
  - Cygwin64 安装目录
  - 默认按你的环境建议配置为：`/cygdrive/c/cygwin64`

- `JOB_JAR`
  - 需要提交的作业 Jar

- `FLINK_MAIN_CLASS`
  - Flink 作业主类
  - 当前默认值：`com.rongzer.flink.job.MysqlToMysqlCdcJob`

- `FLINK_CONFIG_FILE`
  - 业务配置文件路径

- `FLINK_RUN_MODE`
  - `detached` 或 `attached`

- `EXTRA_FLINK_ARGS`
  - 额外的 Flink CLI 参数
  - 例如：`-p 2`

- `EXTRA_PROGRAM_ARGS`
  - 额外的业务参数

#### 本地模式专属项

- `LOCAL_FLINK_HOME`
  - 本机 Flink 安装目录

- `LOCAL_JOBMANAGER`
  - 本机 JobManager 地址

- `AUTO_START_LOCAL_CLUSTER`
  - 是否在提交前自动调用 `start-cluster.sh`

#### 远程模式专属项

- `REMOTE_FLINK_BIN`
  - 当前提交机上可执行的 `flink` 命令路径

- `REMOTE_JOBMANAGER`
  - 远程 JobManager REST 地址

#### 预览模式项

- `PREVIEW_STDOUT_FORMAT`
  - 控制台预览格式

- `PREVIEW_EXPORT_FORMATS`
  - 导出格式列表

- `PREVIEW_OUTPUT`
  - 导出目标路径或基础路径

### 18.8 从 Windows 直接调用 Cygwin Bash

如果你不是先进入 Cygwin 终端，而是希望直接在 Windows 命令行或 PowerShell 中调用，也可以使用：

```powershell
C:\cygwin64\bin\bash.exe -lc "cd /cygdrive/e/IdeaProjects/FlinkPureJob/FlinkPureJob && bash scripts/cygwin/submit-local.sh scripts/cygwin/flink-local.env"
```

远程提交同理：

```powershell
C:\cygwin64\bin\bash.exe -lc "cd /cygdrive/e/IdeaProjects/FlinkPureJob/FlinkPureJob && bash scripts/cygwin/submit-remote.sh scripts/cygwin/flink-remote.env"
```

### 18.9 常见问题

#### 1）脚本提示找不到 `flink`

请检查：

- `LOCAL_FLINK_HOME` 或 `REMOTE_FLINK_BIN` 是否配置正确
- 是否已经转换成 Cygwin 可识别路径，例如 `/cygdrive/d/...`
- Flink 安装目录下是否存在 `bin/flink`

#### 2）脚本提示找不到配置文件或 Jar

请检查：

- `JOB_JAR` 是否已经先打包生成
- `FLINK_CONFIG_FILE` 是否为当前机器真实存在的路径
- 是否误用了 Windows 反斜杠路径且未转换

#### 3）本地模式无法提交，但远程模式正常

通常说明：

- 本地 Flink standalone 集群没有启动
- `LOCAL_JOBMANAGER` 地址不正确
- 本地 `start-cluster.sh` 没有执行成功

#### 4）预览模式执行了，但没有真正启动作业

这是预期行为。`preview` 模式底层调用的是 `preview-plan` 子命令，只负责导出同步计划，不会真正提交 CDC 作业。

### 18.10 本地运维脚本

除了提交脚本外，项目还补充了本地 Flink standalone 集群的常用运维脚本：

- 启动集群：`scripts/cygwin/start-local.sh`
- 停止集群：`scripts/cygwin/stop-local.sh`
- 查看状态：`scripts/cygwin/status-local.sh`

#### 启动本地集群

```bash
bash scripts/cygwin/start-local.sh scripts/cygwin/flink-local.env
```

#### 停止本地集群

```bash
bash scripts/cygwin/stop-local.sh scripts/cygwin/flink-local.env
```

#### 查看本地集群状态

```bash
bash scripts/cygwin/status-local.sh scripts/cygwin/flink-local.env
```

状态脚本会尝试完成两件事：

- 检查 `JobManager` 的 REST 地址是否可访问
- 调用 `flink list` 查看当前作业列表

### 18.11 Windows 包装器

如果你不想先进入 Cygwin 终端，而是希望直接双击或在 Windows CMD / PowerShell 中调用，项目还补充了一套 `bat + ps1` 包装器。

目录：

- PowerShell 调度入口：`scripts/windows/invoke-cygwin.ps1`
- 本地提交：`scripts/windows/submit-local.bat`
- 远程提交：`scripts/windows/submit-remote.bat`
- 启动本地集群：`scripts/windows/start-local.bat`
- 停止本地集群：`scripts/windows/stop-local.bat`
- 查看本地状态：`scripts/windows/status-local.bat`

#### Windows 本地提交

```bat
scripts\windows\submit-local.bat scripts\cygwin\flink-local.env
```

#### Windows 远程提交

```bat
scripts\windows\submit-remote.bat scripts\cygwin\flink-remote.env
```

#### Windows 本地预览

```bat
scripts\windows\submit-local.bat scripts\cygwin\flink-local.env preview
```

#### Windows 启动本地集群

```bat
scripts\windows\start-local.bat scripts\cygwin\flink-local.env
```

#### Windows 停止本地集群

```bat
scripts\windows\stop-local.bat scripts\cygwin\flink-local.env
```

#### Windows 查看本地状态

```bat
scripts\windows\status-local.bat scripts\cygwin\flink-local.env
```

### 18.12 Windows 包装器设计说明

这套包装器的实现方式是：

- `.bat` 负责在 Windows 侧接收参数
- 调用 `scripts/windows/invoke-cygwin.ps1`
- `invoke-cygwin.ps1` 再调用 `C:\cygwin64\bin\bash.exe`
- 最终进入项目目录后执行对应的 `scripts/cygwin/*.sh`

这样做的好处是：

- 不要求用户手工先进入 Cygwin Shell
- 仍然复用同一套 `sh` 逻辑，避免维护两套完全不同的提交实现
- `.bat` 更适合桌面运维和双击执行
- `.ps1` 更适合后续二次扩展，例如统一加日志、加审批、加参数校验

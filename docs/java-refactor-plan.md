# MsgCenter → Java8 + SpringBoot 重构方案

> 生成日期: 2026-03-17
> 当前项目: C++ MsgCenter，~50677行，60+个消息域

---

## 一、核心策略：省Token优先

### Token分级策略

| 任务类型 | Token消耗 | 处理方式 |
|---------|---------|---------|
| 架构设计、接口定义 | 高，需精准 | 用Opus / 人工设计 |
| 实体类/DTO批量生成 | 中，重复度高 | 用Sonnet + 模板 |
| Mapper XML / SQL | 中，结构固定 | 用Sonnet + 映射文档 |
| 业务逻辑（Pack方法） | 高，有状态转换 | 用Sonnet + 详细注释说明 |
| 状态映射/特殊逻辑 | 极高，需精确 | 人工编写或Opus |

**预估总Token: ~120万（省Token方案）vs 170万（无规划方案）**
**节省约30%**

---

## 二、Java项目架构设计（人工确认后不再消耗Token）

```
msgcenter-java/
├── src/main/java/com/uhome/msgcenter/
│   ├── config/          # MQ配置、数据库配置
│   ├── listener/        # MQ消息监听（替代MqMsgListener.cpp）
│   ├── dealer/          # 数据解析分发（替代msgdealer.cpp）
│   │   ├── domain/      # 按域分包，每个域一个Dealer类
│   │   └── DealerRouter.java  # 路由分发（替代handler.cpp逻辑）
│   ├── sender/          # JSON组装+推送（替代MqMsgSend.cpp）
│   │   └── domain/      # 每个域一个PackService类
│   ├── dao/             # 数据库访问（替代servicedb.cpp）
│   │   └── mapper/      # MyBatis Mapper接口
│   ├── model/           # 数据库表对应实体（替代datatypes.h中的struct）
│   │   └── dto/         # JSON输出DTO（替代Pack方法中的JSON结构）
│   ├── cache/           # 数据缓存（替代datacache.cpp）
│   └── util/            # 工具类（Base64、状态转换Map等）
├── src/main/resources/
│   ├── mapper/          # MyBatis XML
│   └── application.yml
└── pom.xml
```

### 关键依赖
```xml
- spring-boot-starter-amqp    <!-- RabbitMQ，替代MQ库 -->
- mybatis-plus-boot-starter   <!-- 替代servicedb.cpp -->
- fastjson2 或 jackson        <!-- 替代RapidJSON -->
- lombok                      <!-- 减少DTO样板代码 -->
- mysql-connector-java
```

---

## 三、分阶段执行计划

### 阶段1：基础骨架（人工 + 少量Sonnet，约10万Token）

**目标：** 搭建项目骨架，不让Sonnet"猜"架构

**步骤：**
1. [ ] 人工创建Maven项目结构
2. [ ] 人工编写`application.yml`（MQ/DB配置）
3. [ ] Sonnet生成MQ监听器基类（给明确Prompt）
4. [ ] Sonnet生成DealerRouter路由框架

**给Sonnet的Prompt模板：**
```
任务：生成Java8 Spring RabbitMQ消息监听器
要求：
- 监听队列: ${queueName}
- 收到消息后，解析消息头中的域编码(dataArea字段)
- 根据域编码路由到对应的Dealer类处理
- 使用策略模式，DealerRouter维护一个Map<Integer, BaseDealer>
- BaseDealer接口有两个方法：handleAdd(String json) / handleDel(String json)
参考：C++原代码中handler.cpp的路由逻辑
```

---

### 阶段2：批量生成实体类（Sonnet，约20万Token）

**策略：一次Prompt批量生成多个实体，不要一个个问**

**执行方式：** 把`表字段映射文档.md`全文贴给Sonnet，一次生成所有Model+DTO

**给Sonnet的Prompt模板：**
```
任务：根据下面的表字段映射文档，生成Java实体类和DTO类
规则：
1. Model类放在 model包，字段名用驼峰，加@TableName @TableId注解(MyBatis-Plus)
2. DTO类放在 model/dto包，字段名与"输出字段"列一致，加@Data @Builder注解(Lombok)
3. 每个表生成一个Model + 一个对应的DTO
4. changeTime统一用String类型

[粘贴表字段映射文档.md全文]

先生成这7个表的：项目(11)、楼栋(14)、单元(15)、房屋(16)、客户(18)、楼层(55)、租赁(56)
```

**预估Token：** 7个表 × 平均约3000 Token/表 ≈ 2.1万输入 + 1.5万输出 = **3.6万Token**

---

### 阶段3：批量生成Mapper（Sonnet，约15万Token）

**策略：给Sonnet提供SQL模板，减少"思考"消耗**

**给Sonnet的Prompt模板：**
```
任务：为下面每个表生成MyBatis-Plus Mapper接口和XML
规则：
1. Mapper接口继承BaseMapper<Model类名>
2. XML中写以下查询：
   - selectByPrimaryKey(主键)
   - selectByUpdateTimeRange(开始时间, 结束时间) -- 用于增量同步
   - 有关联查询的表，额外写关联查询SQL（见备注）

表清单：
- CommunityMapper: tb_uhome_community + 关联organ_com_rel, organ表
- BuildMapper: tb_uhome_build
- UnitMapper: tb_uhome_build_unit + 关联tb_uhome_build
- HouseMapper: tb_uhome_house
- CustomerMapper: customer + 关联cust_ext
- FloorMapper: tb_uhome_floor
- ResLeaseMapper: res_lease
```

---

### 阶段4：批量生成Dealer（Sonnet，约25万Token）

**策略：给Sonnet一个Dealer的完整实现作为模板，其余表按模板批量生成**

**先人工/Opus写一个标准Dealer（CommunityDealer）作为模板：**

```java
// 模板结构（人工确认后交给Sonnet复制）
@Component
public class CommunityDealer extends BaseDealer {

    @Autowired private CommunityMapper mapper;
    @Autowired private CommunityPackService packService;

    @Override
    public void handleAdd(String jsonMsg) {
        // 1. 解析JSON获取主键
        // 2. 查询DB
        // 3. 调用PackService组装JSON
        // 4. 发送MQ
    }

    @Override
    public void handleDel(String jsonMsg) {
        // 删除场景：只输出少量字段
    }
}
```

**然后给Sonnet的Prompt：**
```
任务：参照CommunityDealer的实现，生成以下Dealer类
每个Dealer的逻辑结构完全相同，只有：
- Mapper类名不同
- PackService类名不同
- 主键字段名不同（见下表）

| Dealer类名 | Mapper | 主键字段 |
|-----------|--------|---------|
| BuildDealer | BuildMapper | buildId |
| UnitDealer | UnitMapper | unitId |
| HouseDealer | HouseMapper | houseId |
| CustomerDealer | CustomerMapper | custId |
| FloorDealer | FloorMapper | floorId |
| ResLeaseDealer | ResLeaseMapper | resId |

[粘贴CommunityDealer完整代码]
```

**预估Token：** 一次生成6个 ≈ 5万Token（vs 逐个生成 ≈ 15万Token）
**节省约67%**

---

### 阶段5：PackService（Sonnet + 映射文档，约35万Token）

**这是最复杂的阶段，Pack方法包含状态转换等特殊逻辑**

**策略：把映射文档直接作为上下文，让Sonnet按映射表填空**

**给Sonnet的Prompt模板：**
```
任务：实现CommunityPackService，将DB查询结果组装为JSON消息

输出JSON字段对应关系（来自表字段映射文档）：
| 表字段 | 输出字段 | 说明 |
[粘贴项目信息表那段映射]

规则：
1. 新增/更新场景：输出所有字段
2. 删除场景：只输出 organId, changeTime, thirdCommunityId 等少量字段
3. changeTime：新增取create_time，更新取update_time
4. 关联查询字段：virtualOrganId来自organ_com_rel表，已通过CommunityMapper.selectWithOrgRel查询得到
5. 使用Jackson ObjectMapper组装JSON

返回值：String类型的JSON字符串，直接发送到MQ
```

**特殊逻辑（单独处理，不交给Sonnet猜）：**
```java
// 人工编写状态转换工具类，不消耗Token让Sonnet猜
public class HouseStatusConverter {
    // ChgHouseStatusMap逻辑：从C++源码直接翻译
    private static final Map<String, String> STATUS_MAP = new HashMap<>();
    static {
        STATUS_MAP.put("1", "..."); // 从C++代码抄过来
    }
}
```

---

### 阶段6：缓存层（Sonnet，约10万Token）

替代`datacache.cpp`，使用Spring Cache + Caffeine本地缓存：
```
任务：将C++ datacache中的缓存逻辑迁移到Spring Cache
使用Caffeine作为本地缓存，缓存社区、楼栋等基础数据
```

---

## 四、Token节省技巧汇总

| 技巧 | 节省幅度 |
|-----|---------|
| 批量生成替代逐个生成（Dealer/Model/DTO） | 50~60% |
| 提供模板代码让Sonnet"填空" | 40% |
| 映射文档作为上下文，不让Sonnet分析C++源码 | 30% |
| 特殊逻辑人工处理，不让Sonnet猜 | 避免返工 |
| 一次Prompt生成多个类 | 50% |

---

## 五、优先级排序（关键路径）

```
Week1: 骨架 + 实体类 + Mapper  （约45万Token）
Week2: CommunityDealer+PackService（标准模板）  （约15万Token）
Week3: 批量复制其余6个域的Dealer+PackService  （约40万Token）
Week4: 缓存 + 测试 + 特殊逻辑补全  （约20万Token）

总计: ~120万Token，约$9.6（Sonnet价格 $3/百万输入 + $15/百万输出，混合均价约$8/百万）
```

---

## 六、需人工处理的关键点（不要交给Sonnet）

1. **MQ连接/重连机制** — 原C++有自定义重连逻辑，需仔细迁移
2. **ChgHouseStatusMap / ChgHouseTypeMap** — 状态转换枚举，直接从C++翻译
3. **分域路由逻辑** — DATA_AREA_XXX宏 → Java枚举，路由表人工维护
4. **图片Base64处理** — picContent/faceContent的replaceimg标记逻辑
5. **数据库连接池配置** — 原C++有连接池，Java用Druid配置好再交给Sonnet

---

## 七、与团队协作说明

本文档可直接交给团队成员按以下分工执行：

| 成员 | 负责阶段 | 所需参考文档 |
|-----|---------|------------|
| 架构师 | 阶段1骨架 | 本文档第二节 |
| 开发A | 阶段2实体类 | 表字段映射文档.md |
| 开发B | 阶段3 Mapper | 表字段映射文档.md + servicedb.cpp |
| 开发C | 阶段4 Dealer | CommunityDealer模板 |
| 开发D | 阶段5 PackService | 表字段映射文档.md |
| 开发E | 阶段6 特殊逻辑 | msgdealer.cpp关键函数 |

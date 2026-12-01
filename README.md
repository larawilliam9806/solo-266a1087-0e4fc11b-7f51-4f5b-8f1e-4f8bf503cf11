# 订单库换号演练台

一个 Flask + 本地 PostgreSQL 的演练页：值班员可以挂起两笔入库事务，分别提交，
核对每笔**实际使用的数据库账号**；两笔都占着连接时，还能用有效或无效的连接配置
发起换号，观察排队中的入库请求如何被新账号接手、以及试连失败时如何继续使用旧账号。

## 快速开始

```bash
docker compose up --build
```

打开 <http://localhost:8080>。

* 数据库：PostgreSQL 16，库 `orders`，初始化脚本 `db/init.sql`。
* 两个登录角色模拟两套账号，指向同一个订单库：
  * `order_old` / `oldpass`（页面上的「旧账号」）
  * `order_new` / `newpass`（页面上的「新账号」）
* 应用默认只使用 `order_old`；换号时由页面提交新的 DSN，应用先试连，成功才切换。

停止并清空数据：

```bash
docker compose down -v
```

## 演练脚本

1. 连续点两次 **挂起入库 A**（或 A、B 各一次）：两个连接名额都被借走，事务保持
   `idle in transaction`，页面显示各笔的 `current_user`。
2. 继续点 **追加排队入库**：等候队列最多容纳 **4 笔**，已分到名额的订单已离队、不占
   等候位；排到第 5 笔时页面**立即**提示“等候队列已满，请稍后再试”（HTTP 503），该笔
   不会留在系统里。排队中的订单本身**不占用后台线程**，线程数不随排队笔数上涨。
3. 排队订单自受理起 **20 秒**内若仍未分到名额，会被标记为“排队超时”、腾出等候位，并且
   之后也不会再执行；即使换号试连还没返回，排队照样计时超时。
4. 用 **有效配置** 发起换号（页面上有“填入有效配置”按钮）：
   * 换号被受理，但两笔挂起事务仍占着名额，状态显示“等待名额”；
   * 提交其中一笔挂起事务，名额一空出来，应用**先试连新账号**，试连结果出来前不给排队
     入库分名额；成功后才让排队的入库使用新账号；
   * 另一笔一直借着的连接不受影响，照常提交，记录仍是旧账号；
   * 试连结束后再发起的入库直接使用新账号。
5. **重置演练**，改用 **无效配置** 发起换号：
   * 同样先等名额；名额释放后试连失败，页面报错并显示失败原因；
   * 排队中的入库继续使用旧账号建连，不会被坏配置拖垮。
6. 页面顶部与「连接名额」卡片实时显示占用数与等候队列（`已等候 / 容量 4` 及每笔剩余
   秒数），**任何时刻连接数都不超过 2**，试连也占名额。

也可以用 psql 直接核对：

```bash
docker compose exec db psql -U order_old -d orders \
  -c "SELECT usename, state, query FROM pg_stat_activity WHERE datname='orders';" \
  -c "SELECT order_no, account_label, db_user, note FROM orders ORDER BY id;"
```

## 行为规则

实现集中在 `webapp/pool.py`（名额、队列、超时与换号调度）和 `webapp/jobs.py`
（入库事务与固定工作线程池）：

| 规则 | 实现 |
| --- | --- |
| 最多两条连接，试连也计入 | 两个 `Slot` 状态机；`probing`/`borrowed`/`reserved` 都视为占用 |
| 排队笔数增加，后台线程数不涨 | 排队订单只是队列里的 `Waiter` 对象、无线程；只有分到名额后才提交到固定工作线程池 |
| 等候队列最多 4 笔，已分到名额的不占位 | `enqueue` 在入队前按 `max_waiters=4` 限流；放行即从队列移除，满员抛 `QueueFull`（API 返回 503，页面立即提示稍后再试） |
| 受理 20 秒未分到名额按超时处理 | 每个 `Waiter` 带受理时刻起的截止时间；独立看门狗线程负责过期，腾出等候位且该订单不再参与分名额、不会执行 |
| 试连未返回时排队照样超时 | 看门狗与执行试连的调度线程分离，调度线程阻塞在建连期间超时仍会触发 |
| 换号受理后有空名额先试连 | 调度线程（`_drive`）优先处理待试连的换号，结果出来前不放行排队请求 |
| 其余时候按受理顺序分名额 | 队列是 FIFO `deque`，只放行未过期的队首订单 |
| 已借到连接的事务照常提交/回滚 | 名额借出后不再参与调度，连接与账号标签绑定到借约结束 |
| 试连成功，排队/新来的入库用新账号 | 试连成功才改写 `current_account`，之后放行的请求都按它建连 |
| 试连失败报错，排队入库继续旧账号 | 失败只记录 `SwitchAttempt.error`，不改变 `current_account` |
| 换号受理后不阻塞页面 | `request_switch` 立即返回，页面轮询展示 `waiting → probing → succeeded/failed` |

“实际使用的账号”由事务里执行的 `SELECT current_user` 从服务端读取，而不是信任
页面上的标签；写入 `orders` 表的 `db_user` 也来自这个值。

## 本地开发（不用 Docker）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
createdb orders && psql -d orders -f db/init.sql
export OLD_DATABASE_URL=postgresql://order_old:oldpass@127.0.0.1:5432/orders
export CANDIDATE_DATABASE_URL=postgresql://order_new:newpass@127.0.0.1:5432/orders
export INVALID_DATABASE_URL=postgresql://order_new:wrongpass@127.0.0.1:5432/orders
flask --app webapp.app run --port 8080
```

测试（不依赖真实数据库，使用假连接）：

```bash
python3 -m unittest discover -s tests -v
```

## 目录

```
webapp/
  app.py         Flask 页面与 JSON API（状态、挂起/提交/回滚、换号、重置、队列满 503）
  pool.py        两连接名额池 + 有界等候队列（4 笔/20 秒超时）+ 换号试连调度
  jobs.py        可挂起的入库事务与固定工作线程池（排队订单不占线程）
  config.py      环境变量与连接工厂
  templates/     页面
  static/        样式与轮询脚本
db/init.sql      表结构与两个角色
tests/           连接池、有界队列与作业线程的单元测试（假连接）
Dockerfile
docker-compose.yml
```

## 配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `OLD_DATABASE_URL` | `postgresql://order_old:oldpass@db:5432/orders` | 启动时的旧账号 |
| `CANDIDATE_DATABASE_URL` | `postgresql://order_new:newpass@db:5432/orders` | 页面“填入有效配置” |
| `INVALID_DATABASE_URL` | `postgresql://order_new:wrongpass@db:5432/orders` | 页面“填入无效配置” |
| `OLD_ACCOUNT_LABEL` / `CANDIDATE_ACCOUNT_LABEL` | 旧账号 / 新账号 | 展示名 |
| `DB_CONNECT_TIMEOUT` | `5` | 单次建连/试连超时（秒） |

应用以单 worker、多线程方式运行，演练状态保存在进程内；重启容器会回到初始状态。

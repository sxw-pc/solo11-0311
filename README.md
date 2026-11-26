# 多区服务目录冲突调解台

海港调度在区域分区期间仍会收到信标服务的广告。两区可能分别认为不同所有者持有租约。即使所有者已经统一，两份并行广告也可能指向不同地址。目录必须能解释冲突、保留撤销的适用对象，并在证据齐全时恢复同一个服务身份。

使用 Python 3.11+ 标准库和 SQLite。在项目根目录运行，无需下载安装依赖。

```powershell
python -B -c "import service_merge; print(service_merge.__file__)"
python -B -m service_merge --db harbor.sqlite demo
python -B -m service_merge --db harbor.sqlite audit
python -B -m unittest discover -s tests -v
```

演示依次复现双边持权、证词合并后冻结、同所有者下的分叉广告、只撤一个分支的冲突、新见证后退役和重新启用。`fixtures/*.jsonl` 按文件名排序，每一行都是可独立执行的合成操作。`load FILE` 可逐文件重演；单条操作使用 `LANE VERB RECEIPT JSON_DATA`。下例读取演示最终版的别名。

```powershell
python -B -m service_merge --db harbor.sqlite catalog lookup check-signal '{"realm":"harbors","observer":"east","contract":"national","consumer":"dispatch","alias":"signal"}'
```

| 入口 | 操作 | 持久化对象 |
| --- | --- | --- |
| `leases` | `realm`, `propose`, `vote`, `advance`, `check` | 区域成员、逻辑时钟、租约提案与区域证词 |
| `regional` | `announce`, `withdraw`, `witness`, `exchange`, `frontier`, `inspect` | 广告分支、指明适用对象的墓碑、区域见证、各副本已见证据和传播回执 |
| `catalog` | `charter`, `reconcile`, `lookup` | 独立发布约定、每观察区的封存目录版本与别名索引 |

## 所有权和副本视角

领域配置一次性固定 3 到 9 个区域及多数门槛。对每份提案，同一区域只有一份计票证据。区域为同一服务同一 epoch 的不同提案分别背书时，合并后排除该区的全部同代证词。已到起点的原始多数形成 epoch 围栏，实际授权还需要清除冲突证词后有多数，并且租约在 `[start,end)` 内。因此较高 epoch 争议或到期都不会恢复较旧的所有者。先收到证词但还未收到其提案时，当前所有权暂时无法确认。

事实以 `(区域, 序号)` 编号。副本可以从另一区复制明细或以有界批次补齐，先收到高序号不代表收齐了中间条目。`frontier` 报告已收连续前缀、越过缺口的序号和未知依赖。提案、广告及见证只从指定观察区的实际知识读取；相同证据集合的业务结论不依赖送达排序。

## 广告、墓碑和重新启用

广告带稳定服务键、槽位、授予它的租约和可选父广告列表。因果祖先退居历史，独立并行头一起等待调解。同值广告可以折叠，同时保留全部来源。统一目录隔离地址等业务内容不同的并行头；经过独立批准的区域目录可发布各区合格的限定身份。

`withdraw` 只作用于明确列出的广告和其祖先。`witness` 要求签发区实际知道该墓碑及其完整祖先。多数背书的墓碑仍不能自动覆盖并发的未指定头；这种情况返回 `withdrawal_conflict`。重新启用需要当前合法所有者、准确的最大墓碑集合和每个墓碑各自的多数见证。若还存在未覆的并行头，须明确接纳该分支为父记录或先撤销它。重新启用所用见证是新广告的因果依赖。运营人员更换所有者不会清除墓碑围栏。

## 发布和复验

统一规范键形如 `harbors/lantern/beacon`。区域规范键加 `@east` 等限定。别名索引指向规范键；冲突别名返回 `alias_contested`，仍可检视相互独立的规范记录。`reconcile` 发布该观察区的新目录版本，`lookup` 读取已发布结果，也可指定历史版本。迟来的证据可以影响下一版，已经发布的旧版原样保留。

相同收据 ID 的同内容重送返回旧决定，异内容拒绝。每条输入和决定单独提交。`audit` 使用全新数据库读取原始输入逐条重演，核对历史决定、已见事实、传输证据和发布投影。`snapshot` 用于查看耐久状态。

本地模拟用一个数据库保存多个逻辑副本，隔离通过可见证据集实现。角色只是输入声明。它不建立网络、共识集群或真实签名协议。区域目录存储服务广告及其身份，无容器端点健康缓存、镜像清扫或线协议转换。

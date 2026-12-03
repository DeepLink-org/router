# Router 整理说明

核对日期：2026-12-02。将原先服务于三个场景的 Router 改动整理到同一官方基线，
形成个人仓库的 `feat/v0.1.17-unified-router`，共用源码支持 vLLM 和 LMDeploy。

## 1. 整理前：三个 Router

| **Router** | **来源** | **原服务场景** | **主要额外改动** |
| :--- | :--- | :--- | :--- |
| 1 | [DeepLink-org/router:feat/online_support](https://github.com/DeepLink-org/router/tree/feat/online_support)，`4f71130` | H200 + vLLM | 会话亲和性、developer/Max reasoning 兼容、历史推理字段兼容 |
| 2 | [DeepLink-org/router:main](https://github.com/DeepLink-org/router/tree/main)，`3fca460` | H200 + LMDeploy | LMDeploy P/D、动态注册、token 输入输出、sticky、错误处理及 OTel |
| 3 | 华为部署文档中的官方 Router＋补丁 | 910C + vLLM-Ascend | developer 兼容，以及后端 prompt_logprobs、MegaMoE 修复 |

前两者来自不同的旧官方节点；华为文档未固定 commit，精确基线 unverified。
本次将 Router 层改动统一，vLLM/Ascend 后端补丁仍在各自后端管理。

## 2. 整理后：unified-router

| **项目** | **内容** |
| :--- | :--- |
| 分支 | [Reinerzhou/router:feat/v0.1.17-unified-router](https://github.com/Reinerzhou/router/tree/feat/v0.1.17-unified-router) |
| 官方基线 | [v0.1.17](https://github.com/vllm-project/router/tree/v0.1.17)，`3451e66a8ba5416d3e3e8eb3d9ee604211cde042` |
| 初次整理提交 | `637c0bd5351a21ea6b53a78532b9e7cc567af95d` |
| 补丁来源一 | 原 H200 + vLLM 在线服务：`DeepLink-org/router:feat/online_support` 改动及个人 online 增量 |
| 补丁来源二 | 原 H200 + LMDeploy 服务：`DeepLink-org/router:main` 相对官方的独立改动 |
| 提交构成 | 初次整理相对官方基线新增 17 个提交；本次继续统一公共参数 |
| 使用方式 | 保留 `vllm-router`、`lmdeploy-router` 两个入口，公共参数统一命名 |

新增补丁主要来自这两类服务：vLLM 侧保留在线接口兼容、亲和路由及 P/D 修复，
LMDeploy 侧增加其后端协议、节点注册和调度能力。合并时再补充双框架兼容适配。

华为方案的 developer 需求已由官方基线覆盖，另外两项属于推理后端，因此没有再增加
华为专用 Router 补丁。新版已覆盖的功能不重复实现，旧版本号不沿用。

## 3. 原始补丁如何处理

| **来源与原提交** | **功能** | **整理方式** |
| :--- | :--- | :--- |
| online `9ffe129`、`d4329d7` | 会话 Header、内容亲和性 | 迁移到新版路由接口；内容亲和性默认关闭 |
| online `08aacc6`、`4f71130` | Max reasoning、历史 reasoning_content 输入 | 使用官方 v0.1.17 已有实现 |
| 个人增量 `5ccbdbf`、`a49e995` | JSONL/SSE 观测、Prefill 失败和 checksum 透传 | 保留并适配新版请求生命周期 |
| main `5d5564c` | LMDeploy P/D、动态注册、token 输入输出 | 迁移到新版 Worker/Router 接口 |
| main `0641016`、`2e324f1` | LMDeploy reasoning、按请求数的 sticky | 改为按后端选择行为，保留 vLLM 原有语义 |
| main `e5ddbae`、`7240bc4`、`7312397` | 参数错误与流式后端错误 | 保留错误状态、响应头和正文；规范化 JSON 参数错误 |
| main `5ed60f5`、`c94acdc` | OTel 关联、Python 3.13 支持 | 迁移并适配双入口 |
| main `305d8e9`、`ac17fa5`、`2ed2fa8`、`387e1b2` | Header、developer、JSON 顺序、多模态 | 使用官方已有能力及已迁移的 Header 改动 |
| 华为 developer 补丁 | developer 消息兼容 | 官方已支持原样保留，跳过旧脚本 |
| 华为 prompt_logprobs、MegaMoE 补丁 | vLLM/Ascend 后端修复 | 不放入 Router，按实际后端版本单独判断 |

能复用的功能提交保留原始来源；新版接口适配集中在 `7769376`，
透明 Messages 路由补齐在 `9f1727a`。旧 main 的版本号提交不迁移。

## 4. 统一后的使用方法

**保留 `vllm-router` 和 `lmdeploy-router` 两个入口，公共参数尽量保持原有用法并统一命名。**

前者默认使用 vLLM，后者默认使用 LMDeploy；也可通过 `--backend` 显式指定。
协议和默认行为由代码内部按 backend 区分；在相同后端、相同有效配置下，
保留原有推理协议和路由行为。框架专用配置仍按原服务需要提供。

| **项目** | **统一后的接口** | **按 backend 区分的内部行为** |
| :--- | :--- | :--- |
| 服务入口 | `vllm-router` / `lmdeploy-router` | 分别默认选择 vLLM / LMDeploy |
| 后端选择 | `--backend vllm\|lmdeploy` | 显式覆盖入口的默认后端 |
| regular 地址 | 保留 `--worker-urls` | 转发到对应框架的完整推理实例 |
| 开启 P/D | `--pd-disaggregation` | 选择 vLLM KV connector 或 LMDeploy 握手及 cache migration |
| P/D 地址与策略 | 保留 `--prefill`、`--decode`、`--policy`、`--prefill-policy`、`--decode-policy` | 保留各后端协议及策略约束 |
| 历史推理字段 | 客户端沿用已有消息格式 | vLLM 出站使用 reasoning；LMDeploy 使用 reasoning_content |
| sticky | 保留 `--policy sticky_least_loaded` | vLLM 默认按会话数，LMDeploy 默认按在途请求数 |

默认路由策略是 `cache_aware`。显式使用 `--policy sticky_least_loaded` 时，
`--backend vllm` 默认按活跃会话数分配新会话，`--backend lmdeploy` 默认按在途请求数分配。
已有会话仍保持绑定；只有要覆盖默认负载口径时，才添加 `--sticky-load-metric sessions`
或 `--sticky-load-metric requests`。该参数不影响 `cache_aware` 等其他策略。

### 参数兼容

- `--vllm-pd-disaggregation`、`--lmdeploy-pd-disaggregation` 保留为旧命令兼容别名，
  新命令统一使用 `--backend` 加 `--pd-disaggregation`；旧标记与显式 backend 冲突时报错。
- 已有通用参数保持名称和含义，不再新增 `--vllm-*`、`--lmdeploy-*` 两套公共开关。
- 框架专用参数去掉框架前缀，例如 `--lmdeploy-migration-protocol` 对应
  `--migration-protocol`；RDMA/GDR 等配置同样处理。原名字保留兼容，
  仅在支持该能力的 backend 下生效，不将 LMDeploy 迁移协议强行映射为 vLLM KV connector。
- Rust CLI、Python CLI/配置、帮助信息和启动示例同步采用这套命名。

同一 Router 实例使用同一种后端，worker 池不混用。requests sticky 仅支持 regular；
LMDeploy P/D 支持 Chat/Completions，不支持 `/generate` 和 Responses。
华为场景选择 `--backend vllm`，实际推理后端仍为 vLLM-Ascend。

### 命令示例

下面两组分别使用各自入口；已显式填写 backend，省略时也按入口选择对应后端。
地址由环境变量提供，模型、GPU 和并行拓扑由推理后端配置。

```bash
# regular：保留两个入口，共用参数名称。
vllm-router --backend vllm --worker-urls "$WORKER_URL" --policy sticky_least_loaded
lmdeploy-router --backend lmdeploy --worker-urls "$WORKER_URL" --policy sticky_least_loaded
```

```bash
# P/D：统一开启参数，由 backend 选择协议。
vllm-router --backend vllm --pd-disaggregation \
  --prefill "$PREFILL_URL" --decode "$DECODE_URL" --policy round_robin
lmdeploy-router --backend lmdeploy --pd-disaggregation \
  --prefill "$PREFILL_URL" --decode "$DECODE_URL" --policy round_robin
```

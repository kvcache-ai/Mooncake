# 阅读方法与一手参考

以下是对公开一手材料的简短转述，查阅日期为 2026-11-24。“应用到本 skill”是项目实践归纳，不是作者原话，也不表示作者背书。链接提供方法依据，不能代替当前项目的源码证据。

## Diomidis Spinellis：交替使用自顶向下与自底向上阅读

来源：[Code Reading，作者公开的第 2 章](https://www.spinellis.gr/codereading/spinellisch02.pdf)，尤其是书内第 28 页和第 34 页；[作者书籍主页](https://www.spinellis.gr/codereading/)。

原文讨论从调用上下文推断函数职责、从易理解部分逐步拼出整体，并依据新证据修正猜测；阅读策略应结合自顶向下、自底向上、注释与外部文档。

应用到本 skill：先用入口和组件关系提出模型，再下钻关键结构与实现，最后回到调用链核对模型。不要把“先骨架”误解成只能自顶向下，或把猜测提升为实现事实。

## Marit van Dijk：先看结构，用测试、调试和历史校验

来源：[Tips for reading code，作者原文](https://maritvandijk.com/tips-reading-code/)；[同作者的 JetBrains 阅读教程](https://www.jetbrains.com/guide/java/tutorials/reading-code/)。

原文建议先浏览代码形状或折叠方法体，再展开关心的部分；并利用测试、调试器和 Git 历史理解行为与变化。为理解而做的临时改写不应作为最终改动提交。

应用到本 skill：用“职责表 → 方法骨架 → 关键分支”控制细节层次。测试关注断言和环境；历史按需查阅。实验改写放在隔离副本中，不采用会误撤销用户改动的整仓回退。

## Julia Evans：带着具体问题搜索并实验

来源：[wizard zine](https://jvns.ca/wizard-zine.pdf) 中的 “read the source code” 与 “tips for reading code” 页面。

这些页面通过具体系统问题展示直接查源码的价值，并建议搜索错误消息、使用调试器或小实验辅助理解，同时核对注释是否可信。

应用到本 skill：把“理解日志模块”拆成可回答的问题，如“哪个返回点保证持久化”；用符号、日志文本定位，再检查控制流。仅在静态证据不足时选择最小实验，不因阅读任务而盲目重编译或修改源码。

## Martin Fowler：将理解沉淀成可复用表达

来源：[Workflows of Refactoring](https://martinfowler.com/articles/workflowsOfRefactoring/fallback.html)，其中的 “Comprehension Refactoring” 和 “Two Hats”。

文章讨论把理解代码时形成的知识表达回代码，使后续读者不必重新推导；也区分保持行为的重构与增加功能这两类工作。

应用到本 skill：纯阅读任务将理解沉淀到准确的阶段命名、伪代码、图和解释中。报告写清可观察行为与推测理由；不要把作者关于重构的建议直接转换成修改生产代码的授权。

## 本项目中如何使用这些方法

这些是会话中 OpLog、tenant 解读得到的核对问题。再次阅读时重新搜索当前实现，不把下面内容当作永久架构事实。

| 阅读场景 | 应提出的问题 | 值得追踪的证据 |
| --- | --- | --- |
| OpLog 写入 | 入队、持久化、finalizer、备端应用是否有不同完成点？ | 返回点、writer 状态、等待器、回调线程和 reader |
| tenant 身份 | 合法 ID、注册策略、存在 Namespace、允许增长是否等价？ | 请求解析、注册检查、Namespace 创建、额度检查 |
| tenant 记账 | 失败或早退如何退款，REMOVED 副本何时停止记账？ | Grow、对象写锁释放钩子、MemoryCharge、durable finalizer |
| 可选能力 | 类型名和枚举是否意味着当前配置支持该能力？ | 工厂、开关、条件编译、switch 和实际注册路径 |

例如，对一个返回 `expected` 的日志追加方法，不应只根据签名写“持久化失败会返回错误”。应继续确认方法是否等待后端、调用者是否处理错误、异步错误是否经另一通道报告，才能界定返回值保证。

交付前做一次语义自查：读者能否顺着证据解释一个成功例子和一个关键失败例子；图是否区分直接调用与共享后端；关键数字是否说明计量单位；哪些结论仍只来自静态阅读。无需为这个自查新增测试文件。

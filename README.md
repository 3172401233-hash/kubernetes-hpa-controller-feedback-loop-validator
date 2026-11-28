# kubernetes-hpa-controller-feedback-loop-validator

离线校验 HPA 反馈环：针对“扩容后业务延迟没有下降（新 Pod 冷启动慢），缩容窗口又依据旧指标继续降低副本”这类问题，复现控制器的每一次扩缩容决策，并输出错误扩容、副本下限风险与恢复策略。

> **本工具不连接 Kubernetes。** 它是纯离线仿真/校验库：不访问 API Server、不读取真实集群状态，只消费你提供的指标采样与快照数据，便于在测试或复盘场景中重放时间线。

## 环境

- Node.js >= 24.16.0（使用内置 `node --test`，无第三方依赖）

## 快速开始

```js
import { HpaFeedbackValidator } from './src/validator.js';

const v = new HpaFeedbackValidator({
  minReplicas: 2,
  maxReplicas: 10,
  targets: { cpu: 0.7, latencyMs: 200 },
  metricRoles: { cpu: 'scaling', latencyMs: 'guard' }, // guard 指标只否决缩容，不参与投票
  scaleDownWindowSeconds: 300,
  metricStaleAfterSeconds: 60,
  podReadyTimeoutSeconds: 120,
});

// 每个控制周期喂入一条快照
const decision = v.evaluate({
  timestamp: 1700000000,
  currentReplicas: 2,
  metrics: {
    cpu: { value: 1.4, collectedAt: 1700000000 }, // value 为 null 表示缺失
    latencyMs: { value: 500, collectedAt: 1699999700 }, // collectedAt 过旧判为滞后并丢弃
  },
  pods: [{ name: 'pod-0', ready: true, startedAt: 1699999000 }],
});

// 重放完整时间线后输出分析报告
const report = v.analyze();
// report.erroneousScaleUps   错误扩容（Pod 超时未 ready / 延迟未下降）
// report.replicaFloorRisks   副本下限风险（依据滞后/缺失指标缩容、延迟仍高、触及下限）
// report.recoveryStrategies  恢复策略建议
```

## 决策规则

- **指标滞后**：样本年龄超过 `metricStaleAfterSeconds` 即丢弃，不参与决策。
- **缺失数据**：`value: null` 记为缺失；无有效 scaling 指标时保持现状（hold）。
- **指标冲突**：多个 scaling 指标方向相反时保持现状并标记 `metric_conflict`。
- **快速抖动**：`flapWindowSeconds` 内方向反转达到 `flapThreshold` 次后挂起决策（`flapping_guard`）。
- **缩容保护**：缩容稳定窗口内、Pod 未 ready、或 guard 指标（如延迟）高于目标时禁止缩容。

## 测试

```sh
node --test
```

覆盖场景：冷启动（错误扩容检测）、指标回退（滞后/缺失/旧值回流）、指标冲突、快速抖动、副本下限风险及端到端反馈环。

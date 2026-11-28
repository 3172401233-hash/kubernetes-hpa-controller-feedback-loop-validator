import { test } from 'node:test';
import assert from 'node:assert/strict';
import { HpaFeedbackValidator, Action } from '../src/validator.js';

const T0 = 1_700_000_000;

function makeValidator(overrides = {}) {
  return new HpaFeedbackValidator({
    minReplicas: 2,
    maxReplicas: 10,
    targets: { cpu: 0.7, latencyMs: 200 },
    scaleDownWindowSeconds: 300,
    metricStaleAfterSeconds: 60,
    podReadyTimeoutSeconds: 120,
    ...overrides,
  });
}

function snap({ t, replicas, cpu, latencyMs, pods = [], cpuAge = 0, latAge = 0 }) {
  return {
    timestamp: T0 + t,
    currentReplicas: replicas,
    metrics: {
      cpu: cpu == null ? null : { value: cpu, collectedAt: T0 + t - cpuAge },
      latencyMs: latencyMs == null ? null : { value: latencyMs, collectedAt: T0 + t - latAge },
    },
    pods,
  };
}

function readyPods(n, startedAtOffset = -600) {
  return Array.from({ length: n }, (_, i) => ({
    name: `pod-${i}`,
    ready: true,
    startedAt: T0 + startedAtOffset,
  }));
}

test('正常扩容：指标超目标时按最大期望副本扩容', () => {
  const v = makeValidator();
  const d = v.evaluate(snap({ t: 0, replicas: 2, cpu: 1.4, latencyMs: 400, pods: readyPods(2) }));
  assert.equal(d.action, Action.SCALE_UP);
  assert.equal(d.desiredReplicas, 4); // ceil(2 * 1.4/0.7) = 4
  assert.equal(d.reason, 'metric_above_target');
});

test('容忍带内保持现状', () => {
  const v = makeValidator();
  const d = v.evaluate(snap({ t: 0, replicas: 4, cpu: 0.72, latencyMs: 205, pods: readyPods(4) }));
  assert.equal(d.action, Action.HOLD);
  assert.equal(d.reason, 'within_tolerance');
});

test('冷启动：扩容后 Pod 超时未 ready 且延迟未下降，判定为错误扩容', () => {
  const v = makeValidator();
  const pods = [
    ...readyPods(2),
    { name: 'pod-2', ready: false, startedAt: T0 },
    { name: 'pod-3', ready: false, startedAt: T0 },
  ];
  const up = v.evaluate(snap({ t: 0, replicas: 2, cpu: 1.4, latencyMs: 500, pods: readyPods(2) }));
  assert.equal(up.action, Action.SCALE_UP);

  // 冷启动期间继续高压：扩容被标记 scale_up_while_cold_start
  const during = v.evaluate(snap({ t: 30, replicas: 4, cpu: 1.4, latencyMs: 500, pods }));
  assert.equal(during.action, Action.SCALE_UP);
  assert.ok(during.flags.includes('scale_up_while_cold_start'));

  // 超时后 Pod 仍未 ready，延迟未下降
  v.evaluate(snap({ t: 300, replicas: 4, cpu: 1.4, latencyMs: 520, pods }));
  const report = v.analyze();
  assert.ok(report.erroneousScaleUps.length >= 1);
  const causes = report.erroneousScaleUps.flatMap((e) => e.causes);
  assert.ok(causes.includes('pods_not_ready_within_timeout'));
  assert.ok(causes.includes('latency_not_decreased'));
  assert.ok(report.recoveryStrategies.some((s) => s.includes('冷启动')));
});

test('冷启动：缩容稳定窗口内与 Pod 未 ready 时禁止缩容', () => {
  const v = makeValidator();
  v.evaluate(snap({ t: 0, replicas: 2, cpu: 1.4, latencyMs: 400, pods: readyPods(2) }));
  const pods = [...readyPods(3), { name: 'pod-3', ready: false, startedAt: T0 }];
  // 指标已回落，但处于缩容窗口内
  const d1 = v.evaluate(snap({ t: 60, replicas: 4, cpu: 0.2, latencyMs: 80, pods }));
  assert.equal(d1.action, Action.HOLD);
  assert.equal(d1.reason, 'scale_down_stabilization');
  // 窗口过后 Pod 仍未 ready
  const d2 = v.evaluate(snap({ t: 400, replicas: 4, cpu: 0.2, latencyMs: 80, pods }));
  assert.equal(d2.action, Action.HOLD);
  assert.equal(d2.reason, 'pods_not_ready');
});

test('指标回退：滞后与缺失指标被丢弃，不据此缩容', () => {
  const v = makeValidator();
  // CPU 样本滞后 120s，延迟样本缺失
  const d = v.evaluate(snap({ t: 0, replicas: 4, cpu: 0.1, cpuAge: 120, latencyMs: null, pods: readyPods(4) }));
  assert.equal(d.action, Action.HOLD);
  assert.equal(d.reason, 'no_valid_metrics');
  assert.ok(d.issues.some((i) => i.startsWith('stale_metric:cpu')));
  assert.ok(d.issues.some((i) => i.startsWith('missing_metric:latencyMs')));
});

test('指标回退：旧高指标回流不会触发错误扩容', () => {
  const v = makeValidator();
  // 延迟样本是 5 分钟前的旧高值，CPU 新鲜且处于容忍带内
  const d = v.evaluate(snap({ t: 0, replicas: 3, cpu: 0.68, latencyMs: 900, latAge: 300, pods: readyPods(3) }));
  assert.equal(d.action, Action.HOLD);
  assert.equal(d.reason, 'within_tolerance');
  assert.deepEqual(Object.keys(d.validMetrics), ['cpu']);
});

test('指标冲突：CPU 要求扩容、延迟要求缩容时保持现状', () => {
  const v = makeValidator({ metricRoles: { cpu: 'scaling', latencyMs: 'scaling' } });
  const d = v.evaluate(snap({ t: 0, replicas: 4, cpu: 1.4, latencyMs: 50, pods: readyPods(4) }));
  assert.equal(d.action, Action.HOLD);
  assert.equal(d.reason, 'metric_conflict');
  assert.ok(d.flags.includes('metric_conflict'));
  const report = v.analyze();
  assert.ok(report.recoveryStrategies.some((s) => s.includes('指标冲突')));
});

test('抖动：方向频繁反转后触发 flapping_guard 挂起决策', () => {
  const v = makeValidator({ flapThreshold: 2, flapWindowSeconds: 600 });
  const pods = () => readyPods(4);
  // 交替制造扩/缩事件
  v.evaluate(snap({ t: 0, replicas: 4, cpu: 1.4, latencyMs: 400, pods: pods() })); // up
  v.evaluate(snap({ t: 400, replicas: 6, cpu: 0.1, latencyMs: 50, pods: pods() })); // down（窗口已过）
  v.evaluate(snap({ t: 410, replicas: 5, cpu: 1.4, latencyMs: 400, pods: pods() })); // up
  v.evaluate(snap({ t: 800, replicas: 6, cpu: 0.1, latencyMs: 50, pods: pods() })); // down -> 3 次反转
  const guarded = v.evaluate(snap({ t: 810, replicas: 5, cpu: 1.4, latencyMs: 400, pods: pods() }));
  assert.equal(guarded.action, Action.HOLD);
  assert.equal(guarded.reason, 'flapping_guard');
  assert.ok(guarded.flags.includes('flapping'));
  const report = v.analyze();
  assert.ok(report.recoveryStrategies.some((s) => s.includes('抖动')));
});

test('副本下限风险：延迟仍高时禁止缩容并标记风险', () => {
  const v = makeValidator();
  // CPU 低但延迟高于目标 -> 不允许缩容
  const d = v.evaluate(snap({ t: 0, replicas: 4, cpu: 0.2, latencyMs: 500, pods: readyPods(4) }));
  assert.equal(d.action, Action.HOLD);
  assert.equal(d.reason, 'latencyMs_above_target');
  assert.ok(d.flags.includes('replica_floor_risk'));
});

test('副本下限风险：analyze 标记触及 minReplicas 且延迟仍高的缩容', () => {
  const v = makeValidator({ minReplicas: 2 });
  // 延迟指标缺失，仅 CPU 低 -> 允许缩容，但 analyze 依据快照发现延迟高（此处延迟缺失，改用滞后场景）
  const d = v.evaluate(snap({ t: 0, replicas: 3, cpu: 0.1, cpuAge: 0, latencyMs: null, pods: readyPods(3) }));
  assert.equal(d.action, Action.SCALE_DOWN);
  assert.equal(d.desiredReplicas, 2);
  const report = v.analyze();
  assert.equal(report.replicaFloorRisks.length, 1);
  assert.ok(report.replicaFloorRisks[0].causes.includes('decision_with_missing_metrics'));
  assert.ok(report.recoveryStrategies.some((s) => s.includes('滞后/缺失指标')));
});

test('端到端：扩容未降延迟 + 缩容窗口依据旧指标缩容的完整反馈环', () => {
  const v = makeValidator({ scaleDownWindowSeconds: 120 });
  const up = v.evaluate(snap({ t: 0, replicas: 2, cpu: 1.4, latencyMs: 600, pods: readyPods(2) }));
  assert.equal(up.action, Action.SCALE_UP);

  // 新 Pod 启动慢，延迟未降；窗口内缩容被拦截
  const pods = [...readyPods(3), { name: 'pod-3', ready: false, startedAt: T0 }];
  const blocked = v.evaluate(snap({ t: 60, replicas: 4, cpu: 0.2, latencyMs: 600, pods }));
  assert.equal(blocked.action, Action.HOLD);

  // 窗口过后延迟指标缺失、CPU 低 -> 缩容发生但被 analyze 标记风险
  const down = v.evaluate(snap({ t: 200, replicas: 4, cpu: 0.2, latencyMs: null, pods: readyPods(4) }));
  assert.equal(down.action, Action.SCALE_DOWN);

  const report = v.analyze();
  assert.equal(report.scaleUps, 1);
  assert.equal(report.scaleDowns, 1);
  assert.ok(report.replicaFloorRisks.length >= 1);
  assert.ok(report.recoveryStrategies.length > 0);
});

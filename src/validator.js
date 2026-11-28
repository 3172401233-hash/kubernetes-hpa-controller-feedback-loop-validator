/**
 * HPA 反馈环校验器（离线仿真，不连接 Kubernetes）。
 *
 * 输入每个控制周期的快照（指标采样、当前副本、Pod ready 状态、延迟），
 * 计算控制器每次扩缩容决策，并在整个时间线上检测：
 *   - 错误扩容（扩容后 Pod 未及时 ready 或延迟未下降）
 *   - 副本下限风险（缩容突破安全下限 / 依据滞后指标缩容）
 *   - 恢复策略建议
 */

export const Action = Object.freeze({
  SCALE_UP: 'scale_up',
  SCALE_DOWN: 'scale_down',
  HOLD: 'hold',
});

const DEFAULTS = {
  minReplicas: 1,
  maxReplicas: 10,
  tolerance: 0.1, // 与 HPA 一致的容忍带
  scaleDownWindowSeconds: 300, // 缩容稳定窗口
  scaleUpWindowSeconds: 0, // 扩容稳定窗口（默认立即响应）
  metricStaleAfterSeconds: 60, // 指标滞后阈值
  podReadyTimeoutSeconds: 120, // 冷启动 ready 超时
  flapWindowSeconds: 600, // 抖动统计窗口
  flapThreshold: 3, // 窗口内方向反转次数达到该值即判定抖动
  targets: { cpu: 0.7, latencyMs: 200 },
  // scaling：参与扩缩容投票；guard：不参与投票，仅在高于目标时否决缩容
  metricRoles: { cpu: 'scaling', latencyMs: 'guard' },
};

export class HpaFeedbackValidator {
  constructor(options = {}) {
    this.config = {
      ...DEFAULTS,
      ...options,
      targets: { ...DEFAULTS.targets, ...(options.targets ?? {}) },
      metricRoles: { ...DEFAULTS.metricRoles, ...(options.metricRoles ?? {}) },
    };
    this.decisions = [];
    this.snapshots = [];
    this.scaleEvents = [];
  }

  /**
   * 评估一个控制周期。
   * @param {object} snapshot
   * @param {number} snapshot.timestamp 秒级时间戳
   * @param {number} snapshot.currentReplicas
   * @param {object} snapshot.metrics 形如 { cpu: { value, collectedAt }, latencyMs: null }
   *        value 为 null/缺失表示数据缺失；collectedAt 过旧表示指标滞后
   * @param {Array<{name:string, ready:boolean, startedAt:number}>} [snapshot.pods]
   * @returns 决策对象
   */
  evaluate(snapshot) {
    const cfg = this.config;
    const { timestamp, currentReplicas } = snapshot;
    const pods = snapshot.pods ?? [];
    const issues = [];
    const flags = [];

    // 1. 指标清洗：剔除缺失与滞后样本
    const validMetrics = {};
    for (const [name, sample] of Object.entries(snapshot.metrics ?? {})) {
      if (sample == null || sample.value == null || Number.isNaN(sample.value)) {
        issues.push(`missing_metric:${name}`);
        continue;
      }
      const age = sample.collectedAt == null ? 0 : timestamp - sample.collectedAt;
      if (age > cfg.metricStaleAfterSeconds) {
        issues.push(`stale_metric:${name}(age=${age}s)`);
        continue;
      }
      validMetrics[name] = sample.value;
    }

    // 2. Pod 就绪状态：冷启动中的 Pod 与超时未 ready 的 Pod
    const unreadyPods = pods.filter((p) => !p.ready);
    const coldStarting = unreadyPods.filter((p) => timestamp - p.startedAt < cfg.podReadyTimeoutSeconds);
    const readyOverdue = unreadyPods.filter((p) => timestamp - p.startedAt >= cfg.podReadyTimeoutSeconds);
    if (readyOverdue.length > 0) {
      issues.push(`pod_ready_timeout:${readyOverdue.map((p) => p.name).join(',')}`);
      flags.push('pod_ready_timeout');
    }

    const decision = {
      timestamp,
      currentReplicas,
      action: Action.HOLD,
      desiredReplicas: currentReplicas,
      reason: '',
      validMetrics,
      issues,
      flags,
    };

    // 3. 无有效指标：保持现状，避免基于旧数据决策
    if (Object.keys(validMetrics).length === 0) {
      decision.reason = 'no_valid_metrics';
      return this.#record(decision, snapshot);
    }

    // 4. 逐指标计算期望副本，检测指标冲突（仅 scaling 指标参与投票）
    const ratios = {};
    for (const [name, value] of Object.entries(validMetrics)) {
      const target = cfg.targets[name];
      if (target == null) continue;
      if ((cfg.metricRoles[name] ?? 'scaling') !== 'scaling') continue;
      ratios[name] = value / target;
    }
    if (Object.keys(ratios).length === 0) {
      decision.reason = 'no_scaling_metrics';
      return this.#record(decision, snapshot);
    }
    const upVotes = Object.entries(ratios).filter(([, r]) => r > 1 + cfg.tolerance);
    const downVotes = Object.entries(ratios).filter(([, r]) => r < 1 - cfg.tolerance);

    if (upVotes.length > 0 && downVotes.length > 0) {
      decision.reason = 'metric_conflict';
      decision.flags.push('metric_conflict');
      decision.issues.push(
        `conflict:scale_up=[${upVotes.map(([n]) => n)}] scale_down=[${downVotes.map(([n]) => n)}]`,
      );
      return this.#record(decision, snapshot);
    }

    if (upVotes.length === 0 && downVotes.length === 0) {
      decision.reason = 'within_tolerance';
      return this.#record(decision, snapshot);
    }

    // 5. 抖动防护：近期方向反转过于频繁则挂起
    const flapping = this.#isFlapping(timestamp);
    if (flapping) {
      decision.reason = 'flapping_guard';
      decision.flags.push('flapping');
    }

    if (upVotes.length > 0) {
      // 扩容：取各指标期望副本的最大值
      let desired = Math.max(
        ...upVotes.map(([name]) => Math.ceil(currentReplicas * ratios[name])),
      );
      desired = Math.min(desired, cfg.maxReplicas);
      decision.desiredReplicas = desired;

      if (flapping) return this.#record(decision, snapshot);

      const lastScaleUp = this.#lastEvent(Action.SCALE_UP);
      if (lastScaleUp && timestamp - lastScaleUp.timestamp < cfg.scaleUpWindowSeconds) {
        decision.reason = 'scale_up_stabilization';
        return this.#record(decision, snapshot);
      }
      // 上一轮扩容的 Pod 尚未 ready 就继续扩容：标记风险
      if (coldStarting.length > 0 && lastScaleUp && timestamp - lastScaleUp.timestamp < cfg.podReadyTimeoutSeconds) {
        decision.flags.push('scale_up_while_cold_start');
      }
      decision.action = Action.SCALE_UP;
      decision.reason = 'metric_above_target';
      return this.#record(decision, snapshot);
    }

    // 缩容：取各指标期望副本的最小值，并施加多重保护
    let desired = Math.min(
      ...downVotes.map(([name]) => Math.ceil(currentReplicas * ratios[name])),
    );
    desired = Math.max(desired, cfg.minReplicas);
    decision.desiredReplicas = desired;

    if (flapping) return this.#record(decision, snapshot);

    const lastScaleUp = this.#lastEvent(Action.SCALE_UP);
    if (lastScaleUp && timestamp - lastScaleUp.timestamp < cfg.scaleDownWindowSeconds) {
      decision.reason = 'scale_down_stabilization';
      return this.#record(decision, snapshot);
    }
    if (unreadyPods.length > 0) {
      decision.reason = 'pods_not_ready';
      return this.#record(decision, snapshot);
    }
    // guard 指标（如延迟）仍高于目标时禁止缩容，防止依据滞后的低指标缩容
    for (const [name, role] of Object.entries(cfg.metricRoles)) {
      if (role !== 'guard') continue;
      const value = validMetrics[name];
      const target = cfg.targets[name];
      if (value != null && target != null && value > target * (1 + cfg.tolerance)) {
        decision.reason = `${name}_above_target`;
        decision.flags.push('replica_floor_risk');
        return this.#record(decision, snapshot);
      }
    }

    decision.action = Action.SCALE_DOWN;
    decision.reason = 'metric_below_target';
    if (desired === cfg.minReplicas) decision.flags.push('at_min_replicas');
    return this.#record(decision, snapshot);
  }

  /**
   * 对整个时间线的决策与快照做反馈环分析。
   */
  analyze() {
    const cfg = this.config;
    const erroneousScaleUps = [];
    const replicaFloorRisks = [];
    const strategies = new Set();

    for (const event of this.scaleEvents) {
      if (event.action === Action.SCALE_UP) {
        const at = this.#snapshotAt(event.timestamp);
        const horizon = event.timestamp + cfg.podReadyTimeoutSeconds * 2;
        const after = this.#snapshotAfter(horizon) ?? this.snapshots[this.snapshots.length - 1];
        if (!at || !after || after.timestamp === at.timestamp) continue;

        const podsReadyLate = (after.pods ?? []).some(
          (p) => !p.ready && after.timestamp - p.startedAt >= cfg.podReadyTimeoutSeconds,
        );
        const latBefore = at.metrics?.latencyMs?.value;
        const latAfter = after.metrics?.latencyMs?.value;
        const latencyNotImproved = latBefore != null && latAfter != null && latAfter >= latBefore;

        if (podsReadyLate || latencyNotImproved) {
          erroneousScaleUps.push({
            timestamp: event.timestamp,
            from: event.currentReplicas,
            to: event.desiredReplicas,
            causes: [
              ...(podsReadyLate ? ['pods_not_ready_within_timeout'] : []),
              ...(latencyNotImproved ? ['latency_not_decreased'] : []),
            ],
          });
          if (podsReadyLate) strategies.add('排查冷启动：优化镜像拉取/就绪探针，或在 ready 前暂停继续扩容');
          if (latencyNotImproved) strategies.add('扩容未降低延迟：检查瓶颈是否在下游（DB/依赖服务），避免无效扩容');
        }
      }

      if (event.action === Action.SCALE_DOWN) {
        const at = this.#snapshotAt(event.timestamp);
        const staleUsed = event.issues.some((i) => i.startsWith('stale_metric'));
        const missingUsed = event.issues.some((i) => i.startsWith('missing_metric'));
        const latencyHigh =
          at?.metrics?.latencyMs?.value != null &&
          at.metrics.latencyMs.value > cfg.targets.latencyMs * (1 + cfg.tolerance);
        const hitFloor = event.desiredReplicas <= cfg.minReplicas && latencyHigh;

        if (staleUsed || missingUsed || latencyHigh || hitFloor) {
          replicaFloorRisks.push({
            timestamp: event.timestamp,
            from: event.currentReplicas,
            to: event.desiredReplicas,
            causes: [
              ...(staleUsed ? ['decision_on_stale_metrics'] : []),
              ...(missingUsed ? ['decision_with_missing_metrics'] : []),
              ...(latencyHigh ? ['latency_above_target'] : []),
              ...(hitFloor ? ['min_replicas_below_demand'] : []),
            ],
          });
          strategies.add('缩容前强制校验延迟与 Pod ready，并丢弃滞后/缺失指标');
          if (hitFloor) strategies.add('提高 minReplicas 或按当前延迟推导副本下限');
        }
      }
    }

    const flapCount = this.decisions.filter((d) => d.flags.includes('flapping')).length;
    if (flapCount > 0) {
      strategies.add('检测到抖动：延长缩容稳定窗口或引入冷却期，合并方向相反的指标');
    }
    if (this.decisions.some((d) => d.flags.includes('metric_conflict'))) {
      strategies.add('指标冲突：为指标设置优先级（建议延迟优先于 CPU），冲突时保持现状');
    }

    return {
      totalDecisions: this.decisions.length,
      scaleUps: this.scaleEvents.filter((e) => e.action === Action.SCALE_UP).length,
      scaleDowns: this.scaleEvents.filter((e) => e.action === Action.SCALE_DOWN).length,
      erroneousScaleUps,
      replicaFloorRisks,
      recoveryStrategies: [...strategies],
    };
  }

  reset() {
    this.decisions = [];
    this.snapshots = [];
    this.scaleEvents = [];
  }

  #record(decision, snapshot) {
    this.decisions.push(decision);
    this.snapshots.push(snapshot);
    if (decision.action !== Action.HOLD) this.scaleEvents.push(decision);
    return decision;
  }

  #lastEvent(action) {
    for (let i = this.scaleEvents.length - 1; i >= 0; i -= 1) {
      if (this.scaleEvents[i].action === action) return this.scaleEvents[i];
    }
    return null;
  }

  #isFlapping(timestamp) {
    const cfg = this.config;
    const recent = this.scaleEvents.filter((e) => timestamp - e.timestamp <= cfg.flapWindowSeconds);
    let reversals = 0;
    for (let i = 1; i < recent.length; i += 1) {
      if (recent[i].action !== recent[i - 1].action) reversals += 1;
    }
    return reversals >= cfg.flapThreshold;
  }

  #snapshotAt(timestamp) {
    let best = null;
    for (const s of this.snapshots) {
      if (s.timestamp <= timestamp && (!best || s.timestamp > best.timestamp)) best = s;
    }
    return best;
  }

  #snapshotAfter(timestamp) {
    let best = null;
    for (const s of this.snapshots) {
      if (s.timestamp >= timestamp && (!best || s.timestamp < best.timestamp)) best = s;
    }
    return best;
  }
}

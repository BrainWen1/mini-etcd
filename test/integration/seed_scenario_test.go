package integration

// 种子复现用例。
//
// 这个场景故意让种子决定两件事：
//   - 被隔离的 follower；
//   - 故障期间向多数派写入的条数。
//
// 其余故障注入、等待和断言都走公共 harness。用同一条命令加同一个 -seed
// 重跑，会得到同一条故障时间线；这比“测试里写死一个受害者”更能证明
// seed 生成的故障序列确实可复现。场景结束后统一用 quiesce 做状态比较。

import (
	"fmt"
	"math/rand"
	"testing"
)

// TestScenarioSeededFaultQuiesce 覆盖“随机选受害者 → 注入分区 → 多数派写入
// → 少数派拒绝读/写 → 恢复 → quiesce → 状态一致”。
func TestScenarioSeededFaultQuiesce(t *testing.T) {
	seed := activeTestSeed()
	// 每个场景单独创建 Rand，避免测试执行顺序影响随机序列。
	rng := rand.New(rand.NewSource(seed))

	c, leader := startReadyCluster(t)
	s := newSafetyChecker(c)

	followers := c.followers(leader.id)
	if len(followers) != 2 {
		t.Fatalf("三节点场景应有 2 个 follower，实际 %v", followers)
	}
	victimID := followers[rng.Intn(len(followers))]
	writes := 1 + rng.Intn(3)
	t.Logf("seed 场景: seed=%d victim=%d writes=%d；重跑: %s",
		seed, victimID, writes, rerunCommand(t.Name(), seed))

	// 先写基线并 quiesce，确认起始状态可比较。
	baseTarget := s.put(leader, "seed-base", "0")
	c.waitApplied(c.ids, baseTarget, applyBudget)
	s.assertConverged(c.ids)

	// 隔离随机 follower；leader 与另一个 follower 仍构成多数派。
	c.isolate(victimID)
	s.sample()
	majorityIDs := make([]uint64, 0, len(c.ids)-1)
	for _, id := range c.ids {
		if id != victimID {
			majorityIDs = append(majorityIDs, id)
		}
	}

	// 写 1–3 条键，数量和 key 都由种子决定。
	var target uint64
	for i := 0; i < writes; i++ {
		key := fmt.Sprintf("seed-%d-%d", seed, i)
		value := fmt.Sprintf("value-%d", i)
		target = s.put(leader, key, value)
	}
	c.waitApplied(majorityIDs, target, applyBudget)
	for i := 0; i < writes; i++ {
		key := fmt.Sprintf("seed-%d-%d", seed, i)
		s.assertWriteReadable(majorityIDs, key, fmt.Sprintf("value-%d", i))
	}

	// L-05：少数派不能假成功。
	minority := c.node(victimID)
	s.assertMinorityReadRejected(minority, "seed-base", minorityBudget)
	s.assertMinorityWriteRejected(minority, "seed-minority-write", "x", minorityBudget)

	// 恢复分区，所有节点追平后做最后一次 quiesce + 摘要比较。
	c.healAll()
	c.waitApplied(c.ids, target, applyBudget)
	for i := 0; i < writes; i++ {
		key := fmt.Sprintf("seed-%d-%d", seed, i)
		c.waitValue(c.node(victimID), key, fmt.Sprintf("value-%d", i), applyBudget)
	}
	s.assertConverged(c.ids)

	s.report()
}

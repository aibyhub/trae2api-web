package pool

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"trae2api-web/internal/auth"
)

// expireAtOf 白盒读取账号当前 expireAt。
func (p *Pool) expireAtOf(uid string) int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if e, ok := p.byUID[uid]; ok {
		return e.expireAt
	}
	return -1
}

func TestPickHighestCredits(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.Add(&auth.Auth{UID: "u3"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 500)
	p.SetCredits("u3", 300)
	got := p.Pick()
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
}

func TestPickSkipsCooling(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	p.Cooldown("u1", CoolPlan, time.Hour, "plan limit")
	got := p.Pick()
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
}

func TestPickExpiredCooldownReturnsToHealthy(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCredits("u1", 100)
	p.Cooldown("u1", CoolSoft, time.Millisecond, "429")
	time.Sleep(5 * time.Millisecond)
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("pick=%+v want u1 after cooldown expiry", got)
	}
}

func TestPickNilWhenAllCooling(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolPlan, time.Hour, "x")
	if got := p.Pick(); got != nil {
		t.Fatalf("want nil, got %+v", got)
	}
}

func TestPickExcluding(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	tried := map[string]bool{"u1": true}
	got := p.PickExcluding(tried)
	if got == nil || got.UID != "u2" {
		t.Fatalf("pick=%+v want u2", got)
	}
	tried["u2"] = true
	if got := p.PickExcluding(tried); got != nil {
		t.Fatalf("want nil, got %+v", got)
	}
}

func TestCooldownPersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolPlan, time.Hour, "plan limit")
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.Pick() != nil {
		t.Fatal("cooldown lost after reload")
	}
	st, ok := p2.Status("u1")
	if !ok || st.Reason != "plan limit" {
		t.Errorf("status=%+v ok=%v", st, ok)
	}
}

func TestDisablePersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "session dead")
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.Pick() != nil {
		t.Fatal("disabled account picked after reload")
	}
	st, _ := p2.Status("u1")
	if !st.Disabled || st.Reason != "session dead" {
		t.Errorf("status=%+v", st)
	}
}

func TestReenableIfCredits(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolPlan, time.Hour, "plan limit")
	p.ReenableIfCredits("u1", 500)
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("should reenable, pick=%+v", got)
	}
}

func TestReenableZeroCreditsKeepsCooling(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Cooldown("u1", CoolPlan, time.Hour, "plan limit")
	p.ReenableIfCredits("u1", 0)
	if p.Pick() != nil {
		t.Fatal("zero credits should stay cooling")
	}
}

func TestReenableDoesNotTouchDisabled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "session dead")
	p.ReenableIfCredits("u1", 500)
	if p.Pick() != nil {
		t.Fatal("disabled must not auto-reenable")
	}
}

func TestNoteErrorThreshold(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	for i := 0; i < 2; i++ {
		p.NoteError("u1", 3, 10*time.Minute)
		if p.Pick() == nil {
			t.Fatalf("cooling too early at %d", i+1)
		}
	}
	p.NoteError("u1", 3, 10*time.Minute)
	if p.Pick() != nil {
		t.Fatal("threshold 3 should cool the account")
	}
}

func TestNoteSuccessResetsCounter(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteError("u1", 3, time.Hour)
	p.NoteError("u1", 3, time.Hour)
	p.NoteSuccess("u1")
	p.NoteError("u1", 3, time.Hour)
	p.NoteError("u1", 3, time.Hour)
	if p.Pick() == nil {
		t.Fatal("success should reset error counter")
	}
}

func TestList(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1", Nickname: "nick1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 42)
	p.Cooldown("u2", CoolSoft, time.Minute, "429")
	list := p.List()
	if len(list) != 2 {
		t.Fatalf("list=%d", len(list))
	}
	var s1, s2 Status
	for _, s := range list {
		if s.UID == "u1" {
			s1 = s
		}
		if s.UID == "u2" {
			s2 = s
		}
	}
	if s1.Credits != 42 || s1.Nickname != "nick1" || s1.Disabled || s1.Cooling || s1.SoftCooling {
		t.Errorf("s1=%+v", s1)
	}
	// 软冷却不再写 Cooling（那是硬冷却），改用 SoftCooling/SoftReason 表达
	// （2026-12-11：软冷却只降优先级，账号仍可用、粘性仍能选中它）。
	if !s2.SoftCooling || s2.SoftReason != "429" {
		t.Errorf("s2=%+v", s2)
	}
	if s2.Cooling {
		t.Errorf("soft cooldown must not set hard Cooling flag: s2=%+v", s2)
	}
}

func TestSyncToDirRemovesMissing(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SyncToDir([]*auth.Auth{{UID: "u2"}})
	if p.Pick() == nil || p.Pick().UID != "u2" {
		t.Fatal("u1 should be removed")
	}
	if _, ok := p.Status("u1"); ok {
		t.Fatal("u1 should not exist")
	}
}

func TestRemove(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	if !p.Remove("u1") {
		t.Fatal("remove existing should return true")
	}
	if p.Pick() != nil {
		t.Fatal("u1 should be gone after remove")
	}
	if _, ok := p.Status("u1"); ok {
		t.Fatal("u1 status should not exist")
	}
	if p.Remove("u1") {
		t.Fatal("remove missing should return false")
	}
}

// TestRemoveClearsStateEntry Remove 后 state.json 不再含该条目；
// 模拟「auths 文件也已删」场景：reload（不再 Add 该 uid）后池中无该账号。
func TestRemoveClearsStateEntry(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCredits("u1", 100) // 触发 saveLocked 落盘
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u2", 50)
	p.Remove("u1")
	// reload：不再 Add u1（等价于 auths/trae-u1.json 已被 API 层删除）
	p2 := New(fp)
	if _, ok := p2.Status("u1"); ok {
		t.Fatal("u1 should not be in state after remove + reload")
	}
	if _, ok := p2.Status("u2"); !ok {
		t.Fatal("u2 should remain in state")
	}
	// u2 从 state reload，credits 应保留
	st, _ := p2.Status("u2")
	if st.Credits != 50 {
		t.Errorf("u2 credits lost on reload: %+v", st)
	}
}

func TestSetEnabledSoftSwitch(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCredits("u1", 100)
	if !p.SetEnabled("u1", false, "user paused") {
		t.Fatal("set enabled on existing should return true")
	}
	if p.Pick() != nil {
		t.Fatal("disabled-by-user account should be skipped by Pick")
	}
	st, _ := p.Status("u1")
	if st.Enabled {
		t.Errorf("Enabled flag should be false, got %+v", st)
	}
	if st.Disabled {
		t.Errorf("soft switch must not set Disabled (session dead), got %+v", st)
	}
	if st.Reason != "user paused" {
		t.Errorf("reason should be recorded, got %+v", st)
	}
	// 重新启用
	p.SetEnabled("u1", true, "")
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("re-enabled account should be picked, got %+v", got)
	}
	st2, _ := p.Status("u1")
	if !st2.Enabled {
		t.Errorf("Enabled should be true after re-enable, got %+v", st2)
	}
}

func TestSetEnabledDoesNotAffectDisabled(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Disable("u1", "session dead")
	// session-dead 硬禁用时切软开关不应当作恢复
	p.SetEnabled("u1", true, "")
	if p.Pick() != nil {
		t.Fatal("disabled (session dead) must stay un-pickable even if enabled=true")
	}
	st, _ := p.Status("u1")
	if !st.Disabled {
		t.Errorf("Disabled should remain true, got %+v", st)
	}
}

func TestSetEnabledOnMissing(t *testing.T) {
	p := New("")
	if p.SetEnabled("nope", false, "x") {
		t.Fatal("set enabled on missing should return false")
	}
}

func TestSetEnabledPersistsAcrossReload(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.SetEnabled("u1", false, "paused")
	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if p2.Pick() != nil {
		t.Fatal("soft-disabled account should stay skipped after reload")
	}
	st, _ := p2.Status("u1")
	if st.Enabled || st.Reason != "paused" {
		t.Errorf("soft switch state lost: %+v", st)
	}
}

// TestStateFileBackwardCompat 旧 state.json 无 enabled 字段时，reload 默认按启用处理。
func TestStateFileBackwardCompat(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	// 手写一份无 enabled 字段的旧格式
	old := `{"accounts":{"u1":{"credits":100,"disabled":false,"reason":""}}}`
	if err := os.WriteFile(fp, []byte(old), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("u1 should load from old state")
	}
	if !st.Enabled {
		t.Errorf("missing enabled field should default to true, got %+v", st)
	}
	got := p.Pick()
	if got == nil || got.UID != "u1" {
		t.Fatalf("old-format account should be pickable, got %+v", got)
	}
}

// TestSetPacksAllStaleResetsExpire 全部积分包过期超 48h → expireAt 必须归零，
// 否则 expireBucket 把该账号判为最早过期永远优先选中（1005 死循环，2026-10-25 修复）。
func TestSetPacksAllStaleResetsExpire(t *testing.T) {
	p := New("")
	stale := time.Now().Add(-72 * time.Hour).Unix()
	p.Add(&auth.Auth{UID: "u1"})
	p.SetExpiry("u1", time.Now().Add(24*time.Hour).Unix())
	if got := p.expireAtOf("u1"); got == 0 {
		t.Fatal("precondition: expireAt should be set")
	}
	p.SetPacks("u1", []PackInfo{{Limit: 100, Used: 0, ExpireAt: stale}})
	if got := p.expireAtOf("u1"); got != 0 {
		t.Fatalf("all-stale packs must reset expireAt to 0, got %d", got)
	}
	// 反向：存在仍有效包 → expireAt = 该包到期
	fresh := time.Now().Add(48 * time.Hour).Unix()
	p.SetPacks("u1", []PackInfo{{Limit: 100, Used: 10, ExpireAt: fresh}})
	if got := p.expireAtOf("u1"); got != fresh {
		t.Fatalf("fresh pack expireAt=%d want %d", got, fresh)
	}
}

func TestPickStickyReusesAccount(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	first := p.PickSticky("conv-1", nil)
	if first == nil || first.UID != "u1" {
		t.Fatalf("first pick=%+v want u1", first)
	}
	for i := 0; i < 3; i++ {
		if got := p.PickSticky("conv-1", nil); got == nil || got.UID != "u1" {
			t.Fatalf("sticky pick #%d=%+v want u1", i, got)
		}
	}
}

// 软冷却（CoolSoft）语义变更（2026-12-11）：
// 软冷却只表示「暂时不优先选它」，**不表示不能用**——会话粘性仍应返回该账号，
// 以保住 Trae 提示词缓存（换号 = 缓存冷 = 预填从 11s 变 300s+）。
// 硬冷却（CoolErr / CoolPlan）才真正排除该账号。
func TestPickStickySoftCooldownKeepsAccount(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	first := p.PickSticky("conv-1", nil)
	if first == nil || first.UID != "u1" {
		t.Fatalf("first pick=%+v want u1", first)
	}
	// 软冷却：粘性仍应留在 u1（保缓存），而不是跳到 u2。
	p.Cooldown("u1", CoolSoft, time.Hour, "429")
	second := p.PickSticky("conv-1", nil)
	if second == nil || second.UID != "u1" {
		t.Fatalf("soft cooldown must keep sticky account, got %+v want u1", second)
	}
	// 硬冷却：才真正换号。
	p.Cooldown("u1", CoolErr, time.Hour, "consecutive errors")
	third := p.PickSticky("conv-1", nil)
	if third == nil || third.UID != "u2" {
		t.Fatalf("hard cooldown must fail over, got %+v want u2", third)
	}
	// 冷却解除后仍粘在新账号上，避免来回跳号把缓存打散。
	if got := p.PickSticky("conv-1", nil); got == nil || got.UID != "u2" {
		t.Fatalf("sticky should stay on u2, got %+v", got)
	}
}

func TestPickStickyRespectsTried(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.Add(&auth.Auth{UID: "u2"})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 50)
	first := p.PickSticky("conv-1", nil)
	if first == nil || first.UID != "u1" {
		t.Fatalf("first pick=%+v want u1", first)
	}
	got := p.PickSticky("conv-1", map[string]bool{first.UID: true})
	if got == nil || got.UID != "u2" {
		t.Fatalf("tried pick=%+v want u2", got)
	}
}

func TestPickStickyEmptyKeyFallsBack(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.SetCredits("u1", 100)
	if got := p.PickSticky("", nil); got == nil || got.UID != "u1" {
		t.Fatalf("empty key pick=%+v want u1", got)
	}
	if len(p.sticky) != 0 {
		t.Fatalf("empty key must not create sticky entries, got %d", len(p.sticky))
	}
}

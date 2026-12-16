package cfgcache

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 同一个 key 的并发加载合并成一次查库。
func TestCacheDedupesConcurrentLoads(t *testing.T) {
	c := New[string, int](time.Minute, true)
	var loads atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := c.Get("k", func() (int, error) {
				loads.Add(1)
				<-release
				return 42, nil
			})
			if err != nil || v != 42 {
				t.Errorf("get = %v %v", v, err)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("loads = %d, want 1", loads.Load())
	}
	if v, _ := c.Get("k", func() (int, error) { loads.Add(1); return 0, nil }); v != 42 || loads.Load() != 1 {
		t.Fatalf("cached value not reused")
	}
}

// Delete 必须摘除正在进行中的旧加载，使后续 Get 不等待、不拿到旧结果，且旧加载完成时不破坏新加载或污染缓存。
func TestCacheDeleteDetachesInflightAndPreventsStaleResult(t *testing.T) {
	c := New[string, int](time.Minute, false)

	load1Started := make(chan struct{})
	releaseLoad1 := make(chan struct{})
	load1Done := make(chan int, 1)
	go func() {
		v, err := c.Get("k", func() (int, error) {
			close(load1Started)
			<-releaseLoad1
			return 1, nil
		})
		if err != nil {
			t.Errorf("load1 err = %v", err)
		}
		load1Done <- v
	}()
	<-load1Started

	// 删除 key：摘除 inflight[k] 并递增 gen。
	c.Delete("k")

	// 启动新加载 load2，并让并发读者加入 load2 的 inflight；此时 load1 尚未结束。
	load2Started := make(chan struct{})
	releaseLoad2 := make(chan struct{})
	var load2Calls atomic.Int32
	load2Results := make(chan int, 3)

	go func() {
		v, err := c.Get("k", func() (int, error) {
			load2Calls.Add(1)
			close(load2Started)
			<-releaseLoad2
			return 2, nil
		})
		if err != nil {
			t.Errorf("load2 err = %v", err)
		}
		load2Results <- v
	}()
	<-load2Started

	// load1 完成后不得误删 load2 的 inflight，也不得回写旧值 1。
	close(releaseLoad1)
	if got := <-load1Done; got != 1 {
		t.Fatalf("load1 got = %d, want 1", got)
	}

	// 在 load2 仍在途期间再发起两个并发 Get，应合并到 load2（不能因为 load1 误删 inflight 而重新启动加载）。
	var joiners sync.WaitGroup
	for i := 0; i < 2; i++ {
		joiners.Add(1)
		go func() {
			defer joiners.Done()
			v, err := c.Get("k", func() (int, error) {
				load2Calls.Add(1)
				return 99, nil
			})
			if err != nil {
				t.Errorf("joiner err = %v", err)
			}
			load2Results <- v
		}()
	}
	time.Sleep(30 * time.Millisecond)
	close(releaseLoad2)
	joiners.Wait()

	for i := 0; i < 3; i++ {
		if got := <-load2Results; got != 2 {
			t.Fatalf("post-delete Get #%d = %d, want 2", i, got)
		}
	}
	if calls := load2Calls.Load(); calls != 1 {
		t.Fatalf("load2Calls = %d, want 1 (load1 must not delete load2 inflight)", calls)
	}

	// 缓存中保存的应是新值 2，而非旧值 1。
	v, err := c.Get("k", func() (int, error) {
		load2Calls.Add(1)
		return 3, nil
	})
	if err != nil || v != 2 || load2Calls.Load() != 1 {
		t.Fatalf("cached Get = %d (err=%v, calls=%d), want 2 with cached hit", v, err, load2Calls.Load())
	}
}

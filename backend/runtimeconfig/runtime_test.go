package runtimeconfig

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/scheduler"
)

type fakeHTTPConfigConnector struct {
	cfg connector.HTTPConfig
}

func (f *fakeHTTPConfigConnector) SetHTTPConfig(cfg connector.HTTPConfig) {
	f.cfg = cfg
}

func TestApplyFromFileUpdatesUpstreamConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		Scheduler: config.SchedulerConfig{
			BalanceCron: "",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
		Upstream: config.UpstreamConfig{
			TimeoutSeconds: 45,
			UserAgent:      "custom-agent",
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	channelSvc := channel.NewService(nil, nil, nil, nil, nil, nil)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := New(
		path,
		"",
		log,
		nil,
		channelSvc,
		nil,
		nil,
		nil,
		config.ProxyConfig{},
		config.UpstreamConfig{},
		config.GatewayConfig{},
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, nil, pcfg, log)
		},
	)

	result, err := mgr.ApplyFromFile()
	if err != nil {
		t.Fatalf("ApplyFromFile: %v", err)
	}
	if len(result.AppliedSections) == 0 {
		t.Fatalf("applied sections empty")
	}
	if got := mgr.CurrentUpstream(); got.TimeoutSeconds != 45 || got.UserAgent != "custom-agent" {
		t.Fatalf("current upstream = %#v", got)
	}

	conn := &fakeHTTPConfigConnector{}
	channelSvc.ApplyHTTPConfig(conn)
	if conn.cfg.Timeout != 45*time.Second {
		t.Fatalf("timeout = %s", conn.cfg.Timeout)
	}
	if conn.cfg.UserAgent != "custom-agent" {
		t.Fatalf("user agent = %q", conn.cfg.UserAgent)
	}
}

func TestApplyFromFileUpdatesModelEvalConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	initial := config.ModelEvalConfig{
		Dubias: config.DubiasConfig{
			DataDir:      "./data/dubias-v1",
			AutoDownload: false,
		},
	}
	cfg := &config.Config{
		Scheduler: config.SchedulerConfig{
			BalanceCron: "",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
		ModelEval: config.ModelEvalConfig{
			Dubias: config.DubiasConfig{
				DataDir:        "./data/dubias-v2",
				AutoDownload:   true,
				Sources:        []string{"https://mirror.example/data/"},
				DetectorSHA256: "abc123",
			},
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := New(
		path, "", log, nil, nil, nil, nil, nil,
		config.ProxyConfig{}, config.UpstreamConfig{}, config.GatewayConfig{},
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, nil, pcfg, log)
		},
	)
	mgr.SetModelEvalConfig(initial)

	var calls int
	var last config.ModelEvalConfig
	mgr.SetModelEvalUpdater(func(next config.ModelEvalConfig) {
		calls++
		last = next
	})

	res, err := mgr.ApplyFromFile()
	if err != nil {
		t.Fatalf("first ApplyFromFile: %v", err)
	}
	if calls != 1 {
		t.Fatalf("updater calls = %d, want 1", calls)
	}
	if last.Dubias.DataDir != "./data/dubias-v2" || !last.Dubias.AutoDownload || last.Dubias.DetectorSHA256 != "abc123" ||
		len(last.Dubias.Sources) != 1 || last.Dubias.Sources[0] != "https://mirror.example/data/" {
		t.Fatalf("updated modelEval = %#v", last)
	}
	if cur := mgr.CurrentModelEval(); cur.Dubias.DataDir != "./data/dubias-v2" {
		t.Fatalf("CurrentModelEval = %#v", cur)
	}
	hasSection := false
	for _, s := range res.AppliedSections {
		if s == "modelEval" {
			hasSection = true
		}
	}
	if !hasSection {
		t.Fatalf("AppliedSections missing modelEval: %v", res.AppliedSections)
	}

	// modelEval 段未变化时不再重复替换加载器（保留已缓存的 detector）
	if _, err := mgr.ApplyFromFile(); err != nil {
		t.Fatalf("second ApplyFromFile: %v", err)
	}
	if calls != 1 {
		t.Fatalf("unchanged modelEval should not re-trigger updater, calls = %d", calls)
	}
}

package watcher

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"reverse-proxy/internal/config"
)

type ConfigWatcher struct {
	filePath   string
	interval   time.Duration
	logger     *slog.Logger
	reloadFunc func(newCfg *config.Config) error

	lastModTime time.Time
	wg          sync.WaitGroup
	cancelFunc  context.CancelFunc
}

func NewConfigWatcher(
	filePath string,
	interval time.Duration,
	logger *slog.Logger,
	reloadFunc func(newCfg *config.Config) error,
) *ConfigWatcher {
	if interval <= 0 {
		interval = 2 * time.Second
	}

	info, err := os.Stat(filePath)
	var modTime time.Time
	if err == nil {
		modTime = info.ModTime()
	}

	return &ConfigWatcher{
		filePath:    filePath,
		interval:    interval,
		logger:      logger,
		reloadFunc:  reloadFunc,
		lastModTime: modTime,
	}
}

func (w *ConfigWatcher) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	w.cancelFunc = cancel

	w.wg.Add(1)
	go w.run(ctx)
}

func (w *ConfigWatcher) Stop() {
	if w.cancelFunc != nil {
		w.cancelFunc()
		w.wg.Wait()
	}
}

func (w *ConfigWatcher) run(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := os.Stat(w.filePath)
			if err != nil {
				w.logger.Warn("file watcher stat failed", "file", w.filePath, "error", err)
				continue
			}

			if info.ModTime().After(w.lastModTime) {
				w.lastModTime = info.ModTime()
				w.logger.Info("config file change detected by watcher", "file", w.filePath)

				newCfg, err := config.LoadConfig(w.filePath)
				if err != nil {
					w.logger.Error("watcher failed to parse updated config file", "error", err)
					continue
				}

				if err := w.reloadFunc(newCfg); err != nil {
					w.logger.Error("watcher failed to perform atomic reload", "error", err)
				} else {
					w.logger.Info("config file reloaded successfully by watcher")
				}
			}
		}
	}
}

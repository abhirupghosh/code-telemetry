package watcher

import (
	"io/fs"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/abhirupghosh/code-telemetry/internal/sources"
)

// Watcher emits debounced paths whose contents may have grown.
type Watcher struct {
	roots          []string // recursively watched
	files          []string // watched via their parent dir; only these paths bubble up
	extraBasenames map[string]struct{}
	fsw            *fsnotify.Watcher
	out            chan string
	log            *slog.Logger
	fileSet        map[string]struct{}

	mu        sync.Mutex
	pending   map[string]*time.Timer
	closed    chan struct{}
	closeOnce sync.Once
}

func New(log *slog.Logger, roots, files []string, extraBasenames ...string) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	fileSet := make(map[string]struct{}, len(files))
	for _, f := range files {
		fileSet[f] = struct{}{}
	}
	extras := make(map[string]struct{}, len(extraBasenames))
	for _, name := range extraBasenames {
		extras[name] = struct{}{}
	}
	return &Watcher{
		roots:          roots,
		files:          files,
		extraBasenames: extras,
		fsw:            fsw,
		fileSet:        fileSet,
		out:            make(chan string, 1024),
		log:            log,
		pending:        map[string]*time.Timer{},
		closed:         make(chan struct{}),
	}, nil
}

func (w *Watcher) Events() <-chan string { return w.out }

func (w *Watcher) Close() error {
	w.closeOnce.Do(func() {
		close(w.closed)
		w.mu.Lock()
		for _, t := range w.pending {
			t.Stop()
		}
		w.pending = map[string]*time.Timer{}
		w.mu.Unlock()
	})
	return w.fsw.Close()
}

// Start performs the initial recursive watch registration and begins
// dispatching debounced events. It is non-blocking.
//
// The event loop is spawned BEFORE the recursive walk to close a race
// window: if a new directory is created between the walk visiting its
// parent and Start() returning, fsnotify would emit a Create on the
// parent (already watched) and handle() can pick it up and Add() it.
// If the loop started after the walk, those Create events would fire
// into a closed/unread channel and be lost forever — and since catchup
// only re-walks on daemon startup, lost watches mean lost transcripts.
//
// The flipped race window — events firing for paths the walk hasn't
// registered yet — is benign: the walk itself will register the dirs,
// and catchup re-stats all existing files at startup, so nothing is
// dropped permanently.
func (w *Watcher) Start() error {
	go w.loop()
	for _, root := range w.roots {
		if err := w.addRecursive(root); err != nil {
			w.log.Warn("watch root failed", "root", root, "err", err)
		}
	}
	for _, f := range w.files {
		if err := w.fsw.Add(filepath.Dir(f)); err != nil {
			w.log.Warn("watch file parent failed", "file", f, "err", err)
		}
	}
	return nil
}

func (w *Watcher) addRecursive(root string) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = w.fsw.Add(path)
		}
		return nil
	})
}

func (w *Watcher) loop() {
	for {
		select {
		case ev, ok := <-w.fsw.Events:
			if !ok {
				// Do not close w.out: debounce timers may still send.
				return
			}
			w.handle(ev)
		case err, ok := <-w.fsw.Errors:
			if !ok {
				return
			}
			w.log.Warn("fsnotify error", "err", err)
		case <-w.closed:
			return
		}
	}
}

func (w *Watcher) handle(ev fsnotify.Event) {
	if ev.Op&fsnotify.Create != 0 {
		if info, err := fsStat(ev.Name); err == nil && info.IsDir() {
			if w.underRoot(ev.Name) {
				_ = w.fsw.Add(ev.Name)
			}
			return
		}
	}
	if !w.matchFile(ev.Name) {
		return
	}
	if ev.Op&(fsnotify.Write|fsnotify.Create) == 0 {
		return
	}
	if !w.underRoot(ev.Name) {
		if _, ok := w.fileSet[ev.Name]; !ok {
			return
		}
	}
	w.debounce(ev.Name)
}

func (w *Watcher) matchFile(path string) bool {
	if _, ok := w.fileSet[path]; ok {
		return true
	}
	if strings.HasSuffix(path, ".jsonl") {
		return true
	}
	if _, ok := w.extraBasenames[filepath.Base(path)]; ok {
		return true
	}
	return sources.IsMemoryRelPath(path)
}

func (w *Watcher) underRoot(path string) bool {
	for _, r := range w.roots {
		if strings.HasPrefix(path, r+"/") || path == r {
			return true
		}
	}
	return false
}

func (w *Watcher) debounce(path string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.closed:
		return
	default:
	}
	if t, ok := w.pending[path]; ok {
		t.Stop()
	}
	w.pending[path] = time.AfterFunc(250*time.Millisecond, func() {
		w.mu.Lock()
		delete(w.pending, path)
		w.mu.Unlock()
		select {
		case w.out <- path:
		case <-w.closed:
		}
	})
}

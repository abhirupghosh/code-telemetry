package watcher

import "os"

// fsStat is split out so the watcher can be unit-tested with a fake later.
func fsStat(path string) (os.FileInfo, error) { return os.Stat(path) }

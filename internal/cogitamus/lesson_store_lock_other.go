//go:build !darwin && !linux

package cogitamus

import "sync"

// Hosts without directory flock must use a single process per data directory.
var lessonWriter sync.Mutex

func lockLessonDir(string) (func(), error) {
	lessonWriter.Lock()
	return lessonWriter.Unlock, nil
}

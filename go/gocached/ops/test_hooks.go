//go:build test

package ops

// Helper for stress tests (go/tests). Compiled only with "-tags test", so it won't get into the server

// CountItems returns: live - unique keys which have a value in slab, entries - all hashmap entries (current + old map,
// including stale ones)
func CountItems() (live int, entries int) {
	for _, kvs := range kvstores {
		kvs.mu.RLock()
		entries += len(kvs.key_map) + len(kvs.key_map_old)
		for key, item := range kvs.key_map {
			old, exists := kvs.key_map_old[key]
			if item.Exists() || (exists && old.Exists()) {
				live++
			}
		}
		for key, item := range kvs.key_map_old {
			if _, exists := kvs.key_map[key]; !exists && item.Exists() {
				live++
			}
		}
		kvs.mu.RUnlock()
	}
	return live, entries
}

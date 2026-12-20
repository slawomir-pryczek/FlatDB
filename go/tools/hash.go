package tools

import (
	"hash/maphash"
	"math/bits"
)

var _maphashSeed = maphash.MakeSeed()

func PickShard(key string, shards int) int {
	// Lemire multiply-shift
	// Don't take a 7-bit control tag from `hash >> 57`, because those are the exact same top bits that picked the shard
	// (every key in shard `s` would share the same tag!).
	// Take the tag from one byte lower, like `(hash >> 48) & 0x7f`, or use a second `maphash.Seed` if you hash separately.

	hash := maphash.String(_maphashSeed, key)
	hi, _ := bits.Mul64(hash, uint64(shards))

	return int(hi)
}

package tools

import (
	"hash/crc32"
	"math/bits"
	"unsafe"
)

// PickShard needs to give the same shard for a key in every process. Shard number is also a dump file number, so with
// random seed (maphash) a crash in the middle of a dump would mix files where the key is in 2 different shards
func PickShard(key string, shards int) int {

	// no copy, crc32 is only reading the data
	cs := crc32.ChecksumIEEE(unsafe.Slice(unsafe.StringData(key), len(key)))

	// spread crc over 64 bits, then Lemire multiply-shift
	hi, _ := bits.Mul64(uint64(cs)*0x9E3779B97F4A7C15, uint64(shards))
	return int(hi)
}

/*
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
*/

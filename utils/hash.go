package utils

import (
	_ "runtime"
	"unsafe"
)

type stringStruct struct {
	str unsafe.Pointer
	len int
}

//go:noescape
//go:linkname memhash runtime.memhash
func memhash(p unsafe.Pointer, h, s uintptr) uintptr

// MemHash 是 go map 使用的哈希函数，它利用可用的硬件指令（如果可用 aes 指令则表现为 aeshash）
// 注意：每次进程的哈希种子都会改变。因此，这不能用作持久化哈希
func MemHash(data []byte) uint64 {
	ss := (*stringStruct)(unsafe.Pointer(&data))
	return uint64(memhash(ss.str, 0, uintptr(ss.len)))
}

// MemHashString 是 go map 使用的哈希函数，它利用可用的硬件指令
// （如果可用 aes 指令则表现为 aeshash）
// 注意：每次进程的哈希种子都会改变。因此，这不能用作持久化哈希
func MemHashString(str string) uint64 {
	ss := (*stringStruct)(unsafe.Pointer(&str))
	return uint64(memhash(ss.str, 0, uintptr(ss.len)))
}

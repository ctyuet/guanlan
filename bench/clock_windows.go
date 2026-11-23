//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

// Go 在 Windows 上的单调时钟每 0.5～1 毫秒才前进一次（实测），量不出亚毫秒的请求耗时。
// 这里直接调用 QueryPerformanceCounter，精度约 100 纳秒。
var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	procQPC  = kernel32.NewProc("QueryPerformanceCounter")
	qpcFreq  = func() int64 {
		var f int64
		kernel32.NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&f)))
		return f
	}()
)

const clockSource = "QueryPerformanceCounter"

// nanotime 返回单调递增的纳秒数，只用来计算时间差。
func nanotime() int64 {
	var c int64
	procQPC.Call(uintptr(unsafe.Pointer(&c)))
	// 分两段换算，避免 c*1e9 溢出（计数器频率约 1e7，开机十几分钟后 c*1e9 就会超过 int64）。
	return c/qpcFreq*1e9 + c%qpcFreq*1e9/qpcFreq
}

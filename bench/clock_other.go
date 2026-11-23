//go:build !windows

package main

import "time"

var clockBase = time.Now()

const clockSource = "time.Now（单调时钟）"

// nanotime 返回单调递增的纳秒数，只用来计算时间差。
func nanotime() int64 { return int64(time.Since(clockBase)) }

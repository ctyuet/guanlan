package worker

import "syscall"

// processCPUSeconds 返回本进程已占用的 CPU 时间（用户态加内核态），单位秒。
func processCPUSeconds() float64 {
	var creation, exit, kernel, user syscall.Filetime
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	if err := syscall.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return 0
	}
	// Filetime 以 100 纳秒为单位。
	ticks := func(ft syscall.Filetime) float64 {
		return float64(uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime))
	}
	return (ticks(kernel) + ticks(user)) / 1e7
}

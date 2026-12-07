//go:build !unix && !windows

package worker

func processCPUSeconds() float64 { return 0 }

//go:build !linux

package main

func defaultExecutor(stateDir string, fallback GpuInfo) Executor {
	return NewLocalDirExecutor(stateDir, fallback)
}

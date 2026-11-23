package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type binaries struct {
	worker, demo string
}

// buildBinaries 从仓库源码编译 Worker 和 demo-server，保证压的就是当前 commit 的代码。
func buildBinaries(ctx context.Context, repo, dir string) (binaries, error) {
	exe := ""
	if runtime.GOOS == "windows" {
		exe = ".exe"
	}
	b := binaries{worker: filepath.Join(dir, "worker"+exe), demo: filepath.Join(dir, "demo-server"+exe)}
	steps := [][]string{
		{"build", "-o", b.worker, "./cmd/worker"},
		{"-C", "examples", "build", "-o", b.demo, "./demo-server"}, // examples 是单独的模块
	}
	for _, args := range steps {
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			return binaries{}, fmt.Errorf("go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
	return b, nil
}

// gitInfo 是仓库的版本信息。codeDirty：被测代码（bench/ 以外）有未提交的改动；
// benchDirty：压测器自己有未提交的改动，它不影响被测的 Worker 和 demo-server。
type gitInfo struct {
	commit                string
	codeDirty, benchDirty bool
}

// label 是写进报告文件名的版本：被测代码有未提交的改动时加 -dirty。
func (g gitInfo) label() string {
	if g.codeDirty {
		return g.commit + "-dirty"
	}
	return g.commit
}

func readGit(repo string) gitInfo {
	out, err := exec.Command("git", "-C", repo, "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return gitInfo{commit: "unknown"}
	}
	g := gitInfo{commit: strings.TrimSpace(string(out))}
	if st, err := exec.Command("git", "-C", repo, "status", "--porcelain").Output(); err == nil {
		g.codeDirty, g.benchDirty = dirtyFlags(string(st))
	}
	return g
}

// dirtyFlags 解析 git status --porcelain 的输出（路径相对仓库根目录），
// 区分压测器目录和其他文件的改动。
func dirtyFlags(porcelain string) (code, bench bool) {
	for _, line := range strings.Split(porcelain, "\n") {
		if len(line) < 4 {
			continue
		}
		path := line[3:]
		if _, renamed, ok := strings.Cut(path, " -> "); ok {
			path = renamed
		}
		if strings.HasPrefix(strings.Trim(path, `"`), "bench/") {
			bench = true
		} else {
			code = true
		}
	}
	return code, bench
}

// proc 是压测期间启动的一个子进程，输出写进日志文件。
type proc struct {
	name   string
	cmd    *exec.Cmd
	log    *os.File
	exited chan struct{}
	err    error
}

func startProc(name, bin, logPath string, args ...string) (*proc, error) {
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	p := &proc{name: name, cmd: cmd, log: f, exited: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.exited)
	}()
	return p, nil
}

// stop 直接结束进程。压测结束后不需要优雅关闭。
func (p *proc) stop() {
	if p == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	<-p.exited
	p.log.Close()
}

// waitReady 轮询 url 直到返回 200。进程提前退出或超时都算失败，错误里带上日志路径。
func waitReady(ctx context.Context, p *proc, url string) error {
	deadline := time.Now().Add(15 * time.Second)
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		select {
		case <-p.exited:
			return fmt.Errorf("%s exited during startup (%v), see %s", p.name, p.err, p.log.Name())
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if resp, err := client.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return errors.New(p.name + " not ready after 15s, see " + p.log.Name())
}

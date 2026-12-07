# Guanlan（观澜）常用命令。运行 `make` 或 `make help` 查看全部目标。
#
# ── 外部依赖（本 Makefile 不负责安装）──────────────────────────────
#
#   Go 1.25+
#
#   protoc  make proto 需要。protoc 是 Protobuf 编译器本体，不能用 go install 安装，
#           需要从 https://github.com/protocolbuffers/protobuf/releases 下载
#           （Windows 选 protoc-<版本>-win64.zip），解压后把其中的 bin 目录加入 PATH。
#           本项目当前用 protoc 34.1 生成代码。
#
#   gcc     make test 需要。-race 依赖 cgo，cgo 需要 C 编译器。
#           Linux 一般自带；Windows 需要安装 MinGW-w64 的 gcc（例如 MSYS2 或 w64devkit），
#           并把 gcc 所在目录加入 PATH。
#
#   sh      Windows 上 make 用 PATH 里的 sh.exe 执行命令，需要 Git for Windows 的
#           usr\bin 目录在 PATH 中。下面的命令都按 POSIX sh 语法编写，不要写成 cmd 或
#           PowerShell 语法。Windows 上常用的 GnuWin32 make 是 3.81 版，不要用 3.82 之后才有的特性。
#
# ── protoc 插件（由 make tools 安装，版本固定）─────────────────────────
#
# 插件安装到项目内的 bin/（已在 .gitignore 中忽略），make proto 用 --plugin 显式指定
# 路径，不依赖全局 GOPATH/bin，也不需要把它加入 PATH。
# 升级插件：改下面的版本号，再执行 make proto。插件会自动重装，生成代码随之更新。

PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2

GOEXE   := $(shell go env GOEXE)
BIN_DIR := bin
PROTOC_GEN_GO      := $(BIN_DIR)/protoc-gen-go$(GOEXE)
PROTOC_GEN_GO_GRPC := $(BIN_DIR)/protoc-gen-go-grpc$(GOEXE)

PROTO_DIR   := api/proto
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

# 示例程序（examples/）和压测器（bench/）各自是单独的模块，有自己的 go.mod，SDK 的 go.mod 里不会出现它们的依赖。
# 根目录的 ./... 不包含嵌套模块，所以 test 和 vet 要对它们逐个再跑一遍（go -C 需要 Go 1.21+）。
SUBMODULES := examples bench

# 虚拟机里跑的 Linux 版 Worker 在本机交叉编译，产物在 dist/，手动拷进虚拟机。
# 版本号写进程序（/debug/stats 和启动日志），压测前可以核对虚拟机里跑的是不是这一版。
# 改动未提交时版本号带 -dirty。
DIST_DIR      := dist
LINUX_ARCH    ?= amd64
VERSION       := $(shell git describe --tags --always --dirty 2>/dev/null || echo unknown)
LINUX_LDFLAGS := -s -w -X main.version=$(VERSION)

.DEFAULT_GOAL := help
.PHONY: help tools proto test vet bench build-linux clean

help:
	@echo "Targets:"
	@echo "  make tools   install pinned protoc plugins into ./$(BIN_DIR)"
	@echo "  make proto   generate Go code from $(PROTO_DIR)/*.proto (needs protoc in PATH)"
	@echo "  make test    go test -race for the SDK and $(SUBMODULES) (needs gcc, see top of Makefile)"
	@echo "  make vet     go vet for the SDK and $(SUBMODULES)"
	@echo "  make bench   run all benchmarks with -benchmem"
	@echo "  make build-linux  cross-compile the Worker for Linux into ./$(DIST_DIR) (version $(VERSION))"
	@echo "  make clean   remove ./$(BIN_DIR), ./$(DIST_DIR) and coverage output"

tools: $(PROTOC_GEN_GO) $(PROTOC_GEN_GO_GRPC)

# 依赖 Makefile：改了版本号就会重装。GOBIN 必须是绝对路径。
# go install 发现二进制已是最新时不会改写文件，所以最后 touch 一下，避免每次都重跑。
$(PROTOC_GEN_GO): Makefile
	GOBIN='$(CURDIR)/$(BIN_DIR)' go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	@touch $@

$(PROTOC_GEN_GO_GRPC): Makefile
	GOBIN='$(CURDIR)/$(BIN_DIR)' go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	@touch $@

# 生成的 .pb.go 和 .proto 放在同一目录，要提交进仓库：
# 这样引用 SDK 的项目和 CI 都不需要安装 protoc。
proto: tools
	@command -v protoc >/dev/null 2>&1 || { echo "protoc not found in PATH, see top of Makefile"; exit 1; }
	@test -n "$(PROTO_FILES)" || { echo "no .proto files under $(PROTO_DIR)"; exit 1; }
	protoc -I . \
		--plugin=protoc-gen-go=$(PROTOC_GEN_GO) \
		--plugin=protoc-gen-go-grpc=$(PROTOC_GEN_GO_GRPC) \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)

# -race 需要 cgo，见文件开头关于 gcc 的说明。
# 显式设置 CGO_ENABLED=1：Go 在找不到 gcc 时会默认关闭 cgo，装好 gcc 后也以这里为准。
test:
	@command -v "$$(go env CC)" >/dev/null 2>&1 || { echo "C compiler '$$(go env CC)' not found: go test -race needs cgo."; echo "On Windows install MinGW-w64 gcc and add it to PATH (see top of Makefile)."; exit 1; }
	CGO_ENABLED=1 go test -race ./...
	@for m in $(SUBMODULES); do echo "CGO_ENABLED=1 go -C $$m test -race ./..."; CGO_ENABLED=1 go -C $$m test -race ./... || exit 1; done

vet:
	go vet ./...
	@for m in $(SUBMODULES); do echo "go -C $$m vet ./..."; go -C $$m vet ./... || exit 1; done

bench:
	go test -run '^$$' -bench . -benchmem ./...

# CGO_ENABLED=0：静态链接，不依赖系统的 C 库，任何 Linux 镜像（包括 alpine）里都能直接运行。
build-linux:
	GOOS=linux GOARCH=$(LINUX_ARCH) CGO_ENABLED=0 go build -trimpath -ldflags '$(LINUX_LDFLAGS)' -o $(DIST_DIR)/guanlan-worker ./cmd/worker
	@echo "built $(DIST_DIR)/guanlan-worker ($(VERSION), linux/$(LINUX_ARCH))"

clean:
	rm -rf $(BIN_DIR) $(DIST_DIR) coverage.out

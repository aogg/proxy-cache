# 版本号维护说明

- 版本号唯一来源：`proxy/proxy.go` 中的 `var Version = "1.4.0"`；当前版本：`1.4.0`。
- 格式：语义化版本 `MAJOR.MINOR.PATCH`，不带 `v` 前缀。
- 升级时只改上述一处，并同步更新本行当前版本；不要在别处写死版本号。
- 升级规则：破坏性变更升 MAJOR，新增功能升 MINOR，问题修复升 PATCH，高位升级后低位归零。
- 构建临时覆盖：`CGO_ENABLED=0 go build -ldflags "-X proxy-cache/proxy.Version=1.2.3" -o proxy-cache .`（正式版本仍写回源码，模块改名时同步包路径；CGO_ENABLED=0 纯静态编译，兼容 Alpine 等无 glibc 的生产镜像）。
- 启动时第一条日志会输出当前版本号（`version(版本)=<版本>`），其余展示与引用自动生效。


# 需要测速核对的时候
## docker
- 下载chrome镜像，
- 每次下载前清除镜像缓存
- 重复下载镜像5轮，每轮最长10分钟。这样才能得到稳定的下载速度
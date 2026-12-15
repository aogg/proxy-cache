# 版本号维护说明

- 版本号唯一来源：`proxy/proxy.go` 中的 `var Version = "1.0.0"`；当前版本：`1.0.0`。
- 格式：语义化版本 `MAJOR.MINOR.PATCH`，不带 `v` 前缀。
- 升级时只改上述一处，并同步更新本行当前版本；不要在别处写死版本号。
- 升级规则：破坏性变更升 MAJOR，新增功能升 MINOR，问题修复升 PATCH，高位升级后低位归零。
- 构建临时覆盖：`go build -ldflags "-X proxy-cache/proxy.Version=1.2.3" -o proxy-cache .`（正式版本仍写回源码，模块改名时同步包路径）。
- 启动时第一条日志会输出当前版本号（`version(版本)=<版本>`），其余展示与引用自动生效。

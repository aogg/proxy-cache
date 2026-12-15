// admin.go —— HTTP 管理命令入口（默认关闭）：路由前缀 /_proxy-cache/admin/v1/，
// 复用现有监听端口，在进入代理流程（ACL / 域名规则 / 回源）之前独立分流。
// 负责：启用开关（关闭一律 404 不暴露存在性）、来源 IP 白名单（admin.allowed-cidrs）、
// Bearer 令牌鉴权（常量时间比较、不记录令牌）、HTTP 方法与子路径分发、统一 JSON 输出。
package proxy

import (
	"crypto/subtle"
	"encoding/json"
	"net"
	"net/http"
	"strings"
)

const (
	// adminPrefix 管理命令路由前缀：不在 /v2/ 下、也不是完整 URL，不会与代理目标冲突。
	adminPrefix = "/_proxy-cache/admin/v1/"
	// adminDockerCachePath 删除/查询已缓存 Docker 镜像的管理命令路径（GET 查询预览 / DELETE 删除）。
	adminDockerCachePath = adminPrefix + "docker-cache"
	// adminNotFoundMessage 管理命令未启用与未知管理子路径共用的通用 404 文案：
	// 不提示 admin.enabled 等配置项，避免泄露管理命令的存在性。
	adminNotFoundMessage = "未找到"
)

// isAdminPath 判断请求路径是否属于管理命令前缀范围（等于前缀或以该前缀开头）。
func isAdminPath(p string) bool {
	return p == adminPrefix || strings.HasPrefix(p, adminPrefix)
}

// adminErrorResponse 管理命令错误响应 JSON（统一结构）。
type adminErrorResponse struct {
	// OK 恒为 false，表示本次管理命令失败。
	OK bool `json:"ok"`
	// Error 中文错误说明（不包含令牌等敏感信息）。
	Error string `json:"error"`
}

// serveAdmin 管理命令统一入口：启用开关 -> 子路径 -> 来源 IP -> 令牌 -> 方法 -> 业务处理。
func (s *Server) serveAdmin(w http.ResponseWriter, r *http.Request) {
	// 未启用时返回与未知管理子路径一致的通用 404：不提示管理命令/配置项是否存在
	//（注意普通非管理未知路径仍走代理流程，并非该 404）
	if s.cfg == nil || !s.cfg.Admin.Enabled {
		s.writeAdminError(w, http.StatusNotFound, adminNotFoundMessage)
		return
	}
	// 仅支持已知子路径，未知管理子路径返回同一通用 404
	if r.URL.Path != adminDockerCachePath {
		s.writeAdminError(w, http.StatusNotFound, adminNotFoundMessage)
		return
	}
	// 来源 IP 白名单（按 TCP 对端地址判断，不信任 X-Forwarded-For 等可伪造请求头）
	if !s.adminRemoteAllowed(r) {
		s.log.Warn("管理命令认证失败", "remote", r.RemoteAddr, "path", r.URL.Path, "status", http.StatusForbidden)
		s.writeAdminError(w, http.StatusForbidden, "来源 IP 不在 admin.allowed-cidrs 白名单内")
		return
	}
	// Bearer 令牌认证（常量时间比较；失败日志绝不包含令牌/Authorization 原文）
	if !s.adminAuthorized(r) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		s.log.Warn("管理命令认证失败", "remote", r.RemoteAddr, "path", r.URL.Path, "status", http.StatusUnauthorized)
		s.writeAdminError(w, http.StatusUnauthorized, "未提供或提供了错误的管理令牌（请使用 Authorization: Bearer <token>）")
		return
	}
	// 方法限制：仅 GET（查询预览）与 DELETE（删除）
	if r.Method != http.MethodGet && r.Method != http.MethodDelete {
		w.Header().Set("Allow", "GET, DELETE")
		s.writeAdminError(w, http.StatusMethodNotAllowed, "管理命令仅支持 GET（查询预览）与 DELETE（删除），收到 "+r.Method)
		return
	}
	s.handleAdminDockerCache(w, r)
}

// adminRemoteAllowed 判断请求来源 IP 是否满足 admin.allowed-cidrs：
// 白名单为空 = 不限制来源 IP（仍需令牌）；非空时必须解析出对端 IP 且落在任一 CIDR 内。
// 配置非法 CIDR 时 Validate 已在启动阶段拦截，这里解析失败按不匹配处理（fail-closed）。
func (s *Server) adminRemoteAllowed(r *http.Request) bool {
	cidrs := s.cfg.Admin.AllowedCIDRs
	if len(cidrs) == 0 {
		return true
	}
	ip := adminRemoteIP(r.RemoteAddr)
	if ip == nil {
		return false
	}
	for _, raw := range cidrs {
		_, network, err := net.ParseCIDR(strings.TrimSpace(raw))
		if err != nil || network == nil {
			continue
		}
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

// adminRemoteIP 从 RemoteAddr 提取对端 IP（兼容 host:port 与裸 IP 两种形态）。
func adminRemoteIP(remote string) net.IP {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		host = remote
	}
	host = strings.Trim(host, "[]")
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i] // IPv6 zone 后缀不属于 IP 本体
	}
	return net.ParseIP(host)
}

// adminAuthorized 校验 Authorization: Bearer <token>：使用固定时间比较，避免时序侧信道；
// 未配置令牌/缺少令牌/格式不正确/令牌不一致一律返回 false。
func (s *Server) adminAuthorized(r *http.Request) bool {
	expected := s.cfg.Admin.Token
	if expected == "" {
		return false
	}
	provided := adminBearerToken(r)
	if provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) == 1
}

// adminBearerToken 从 Authorization 请求头解析 Bearer 令牌（方案名大小写不敏感）。
func adminBearerToken(r *http.Request) string {
	fields := strings.Fields(r.Header.Get("Authorization"))
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return ""
	}
	return fields[1]
}

// writeAdminJSON 写出管理命令 JSON 响应（统一 Content-Type 与状态码；写失败仅 Warn 留痕）。
func (s *Server) writeAdminJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		s.log.Warn("写管理命令响应失败", "status", status, "err", err)
	}
}

// writeAdminError 写出管理命令错误 JSON（结构 {ok:false,error:"..."}）。
func (s *Server) writeAdminError(w http.ResponseWriter, status int, msg string) {
	s.writeAdminJSON(w, status, adminErrorResponse{OK: false, Error: msg})
}

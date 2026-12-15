// admin_docker_cache.go —— 删除已缓存的 Docker 镜像（HTTP 管理命令业务实现）：
// 查询参数解析与校验 -> 扫描 cfg.ActiveCacheDirs() 各缓存目录（只读元信息不读响应体）
// -> 按镜像仓库名 / 入站 Host / digest（sha256:...）/ scope=docker 匹配正式条目与半截文件
// -> GET（或 DELETE dry_run=true）只返回统计与明细，DELETE 逐 key 调用 cache.DeleteKey
// 原子删除并汇总失败（幂等；单个失败不影响其余 key）。
// 详细参数、返回字段与 curl 示例见 docs/命令.md。
package proxy

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"proxy-cache/cache"
)

const (
	// adminMaxFilterItems 单次请求 image / digest 各自去重后的数量上限。
	adminMaxFilterItems = 50
	// adminDefaultLimit GET 明细返回默认条数上限。
	adminDefaultLimit = 200
	// adminMaxLimit GET 明细返回条数上限（超过按上限截断）。
	adminMaxLimit = 1000
)

// adminDockerFilter 管理命令生效的筛选条件（images/digests 内为 OR，不同条件之间为 AND；
// scope=docker 独立使用不与其它筛选混用）。
type adminDockerFilter struct {
	// Images 镜像仓库名列表（完整精确匹配，来自重复的 image 参数，已去重）。
	Images []string
	// Host 入站 Host 过滤（小写归一化；空串表示不限制）。
	Host string
	// Digests 内容摘要列表（已归一化为 sha256:<64位小写十六进制>，已去重）。
	Digests []string
	// Scope 筛选范围（仅支持 docker 或空串）。
	Scope string
}

// adminFiltersEcho 响应中回显生效的筛选条件。
type adminFiltersEcho struct {
	// Images 生效的镜像仓库名列表（无则空数组 []）。
	Images []string `json:"images"`
	// Host 生效的入站 Host 过滤（无则空串）。
	Host string `json:"host"`
	// Digests 生效的摘要列表（无则空数组 []）。
	Digests []string `json:"digests"`
	// Scope 生效的筛选范围（无则空串）。
	Scope string `json:"scope"`
}

// adminScanned 本次扫描范围统计。
type adminScanned struct {
	// Dirs 扫描的缓存目录数。
	Dirs int `json:"dirs"`
	// Files 扫描的缓存相关文件数（正式条目 + 半截 + 半截元数据）。
	Files int `json:"files"`
}

// adminMatched 匹配到的缓存产物统计。
type adminMatched struct {
	// Entries 匹配到的正式缓存条目数。
	Entries int `json:"entries"`
	// PartFiles 匹配到的 .part- 半截正文文件数。
	PartFiles int `json:"part_files"`
	// PartMetaFiles 匹配到的 .partmeta- 半截元数据文件数。
	PartMetaFiles int `json:"partmeta_files"`
	// Bytes 匹配条目的响应体总字节（正式条目为文件大小减去文件头与元信息；半截为文件大小）。
	Bytes int64 `json:"bytes"`
}

// adminDeleted 实际删除统计（仅 DELETE 响应出现）。
type adminDeleted struct {
	// Entries 实际删除的正式缓存条目数。
	Entries int `json:"entries"`
	// PartFiles 实际删除的半截正文文件数。
	PartFiles int `json:"part_files"`
	// PartMetaFiles 实际删除的半截元数据文件数。
	PartMetaFiles int `json:"partmeta_files"`
	// Bytes 实际删除释放的字节数（正式条目响应体 + 半截正文）。
	Bytes int64 `json:"bytes"`
}

// adminSkipped 跳过与失败统计。
type adminSkipped struct {
	// LegacyUntaggedEntries 没有目标字段（升级前旧缓存）且所属缓存键未命中筛选的正式
	// 条目数（无法判断归属，跳过；同 key 其它产物命中筛选时该 key 整体删除，不计入此处）。
	LegacyUntaggedEntries int `json:"legacy_untagged_entries"`
	// LegacyUntaggedParts 无法归属且所属缓存键未命中筛选的旧半截数（无目标字段或无
	// 元数据，跳过；同 key 其它产物命中筛选时该 key 整体删除，不计入此处）。
	LegacyUntaggedParts int `json:"legacy_untagged_parts"`
	// Failed 失败项数（与 errors 数组条数一一对应：包含获取缓存实例/扫描目录失败与
	// 单 key 删除失败）。
	Failed int `json:"failed"`
}

// adminItem GET 查询 / DELETE dry_run 返回的明细项。
type adminItem struct {
	// Key 缓存键（文件名）。
	Key string `json:"key"`
	// Kind 条目类型：entry（正式缓存条目）/ part（半截正文）/ partmeta（半截元数据）。
	Kind string `json:"kind"`
	// File 文件完整路径。
	File string `json:"file"`
	// TargetKind 目标类型（path/url）。
	TargetKind string `json:"target_kind"`
	// Host 入站 Host（仅路径目标有值）。
	Host string `json:"host"`
	// Target 目标标识（路径目标为去查询串的路径；完整 URL 为脱敏后的 scheme://host/path）。
	Target string `json:"target"`
	// Image 解析出的镜像仓库名（非 docker 或无法解析为空串）。
	Image string `json:"image"`
	// Digest 解析出的 digest（manifest digest 或 blob digest；无法解析为空串）。
	Digest string `json:"digest"`
	// SizeBytes 条目响应体字节数（半截为文件大小；半截元数据为元数据文件大小）。
	SizeBytes int64 `json:"size_bytes"`
	// StoredAt 写入/更新时间（RFC3339 UTC；无则 null）。
	StoredAt *string `json:"stored_at"`
	// ExpiresAt 过期时间（RFC3339 UTC；TTL=0 永不过期或半截无 TTL 时为 null）。
	ExpiresAt *string `json:"expires_at"`
}

// adminItemError 删除失败明细。
type adminItemError struct {
	// Dir 所在缓存目录。
	Dir string `json:"dir"`
	// Key 缓存键。
	Key string `json:"key"`
	// Step 处理步骤（如 delete_key / scan / acquire）。
	Step string `json:"step"`
	// Error 错误说明。
	Error string `json:"error"`
}

// adminDockerCacheResponse 管理命令成功响应 JSON 结构（GET 与 DELETE 共用）。
type adminDockerCacheResponse struct {
	// OK 所有扫描与删除操作是否全部成功（任一失败——含 GET 查询扫描失败或 DELETE
	// 单 key 删除失败——为 false，响应状态码 500）。
	OK bool `json:"ok"`
	// DryRun GET 恒 true；DELETE 由 dry_run 参数决定（默认 false）。
	DryRun bool `json:"dry_run"`
	// Filters 回显生效的筛选条件。
	Filters adminFiltersEcho `json:"filters"`
	// Scanned 扫描范围统计。
	Scanned adminScanned `json:"scanned"`
	// Matched 匹配统计。
	Matched adminMatched `json:"matched"`
	// Deleted 实际删除统计（仅 DELETE 出现；dry_run=true 时为全 0）。
	Deleted *adminDeleted `json:"deleted,omitempty"`
	// Skipped 跳过与失败统计。
	Skipped adminSkipped `json:"skipped"`
	// Items 明细数组（仅 GET 或 DELETE dry_run=true 出现；无匹配时为空数组 []）。
	Items *[]adminItem `json:"items,omitempty"`
	// Errors 失败明细（仅在失败时出现）。
	Errors []adminItemError `json:"errors,omitempty"`
	// DurationMS 本次管理命令耗时（毫秒）。
	DurationMS int64 `json:"duration_ms"`
}

// parseAdminDockerQuery 解析并校验查询参数（GET / DELETE 共用），返回生效筛选条件、
// GET 明细上限与是否预演（GET 恒为 true）。违反任何规则返回中文错误说明（调用方回 400）。
func parseAdminDockerQuery(r *http.Request) (adminDockerFilter, int, bool, error) {
	filter := adminDockerFilter{Images: make([]string, 0), Digests: make([]string, 0)}
	// 使用 url.ParseQuery 并显式检查解析错误（不能用忽略错误的 r.URL.Query()）：
	// 畸形百分号编码（如 dry_run=%zz）或未转义分号（如 dry_run=true;foo=bar）等会导致
	// 参数被静默丢弃/截断，若继续按默认 dryRun=false 处理会变成真实删除——解析出错一律
	// 直接返回 400，绝不降级为默认值执行。
	q, qerr := url.ParseQuery(r.URL.RawQuery)
	if qerr != nil {
		return filter, 0, false, fmt.Errorf("查询参数解析失败（存在非法百分号编码、未转义分号或格式错误），已拒绝执行: %v", qerr)
	}

	// //////////////////  校验参数  start  ////////////////////////////////////////////////
	// 按 tag 删除明确拒绝：tag 本身不缓存，无法按 tag 删除
	if _, hasTag := q["tag"]; hasTag {
		return filter, 0, false, errors.New("不支持按 tag 删除：tag 本身不缓存，无法按 tag 删除；请用镜像名（image=<仓库名>）删除整个镜像缓存，或用 digest=sha256:<摘要> 精确删除")
	}
	// image：可重复；非空、不能以 / 开头或结尾、不能包含 ..；含冒号按 tag 形态拒绝
	for _, raw := range q["image"] {
		img := strings.TrimSpace(raw)
		if img == "" {
			return filter, 0, false, errors.New("image 参数不能为空")
		}
		if strings.HasPrefix(img, "/") || strings.HasSuffix(img, "/") {
			return filter, 0, false, errors.New("image 参数不能以 / 开头或结尾，请填写完整镜像仓库名（如 library/nginx）")
		}
		if strings.Contains(img, "..") {
			return filter, 0, false, errors.New("image 参数不能包含 ..，请填写正确的镜像仓库名")
		}
		if strings.Contains(img, ":") {
			return filter, 0, false, errors.New("tag 不缓存，无法按 tag 删除（image 参数收到含冒号的仓库名/标签形态）；请用镜像名删除整个镜像缓存，或用 digest=sha256:<摘要> 精确删除")
		}
		if !adminStringInSlice(filter.Images, img) {
			filter.Images = append(filter.Images, img)
		}
	}
	// digest：可重复；必须 sha256: + 64 位十六进制（容忍大写并归一化小写）
	for _, raw := range q["digest"] {
		d := strings.TrimSpace(raw)
		if d == "" {
			return filter, 0, false, errors.New("digest 参数不能为空")
		}
		if !isValidAdminDigest(d) {
			return filter, 0, false, errors.New("digest 格式非法：必须为 sha256: 加 64 位十六进制字符（例如 sha256:<64位十六进制>），收到 " + strconv.Quote(d))
		}
		d = strings.ToLower(d)
		if !adminStringInSlice(filter.Digests, d) {
			filter.Digests = append(filter.Digests, d)
		}
	}
	// 数量上限（去重后）
	if len(filter.Images) > adminMaxFilterItems {
		return filter, 0, false, errors.New("image 数量超过上限 50 个（去重后 " + strconv.Itoa(len(filter.Images)) + " 个），请分批调用")
	}
	if len(filter.Digests) > adminMaxFilterItems {
		return filter, 0, false, errors.New("digest 数量超过上限 50 个（去重后 " + strconv.Itoa(len(filter.Digests)) + " 个），请分批调用")
	}
	// host：大小写不敏感，归一化为小写精确匹配
	filter.Host = strings.ToLower(strings.TrimSpace(q.Get("host")))
	// scope：只接受 docker（小写归一化）；与 image/host/digest 不能同时出现
	if scopeVals, ok := q["scope"]; ok {
		if len(scopeVals) > 1 {
			return filter, 0, false, errors.New("scope 参数只能传递一次")
		}
		scope := strings.ToLower(strings.TrimSpace(scopeVals[0]))
		if scope != "docker" {
			return filter, 0, false, errors.New("scope 仅支持 docker（清理全部 Docker 路径目标缓存），收到 " + strconv.Quote(scopeVals[0]))
		}
		filter.Scope = scope
	}
	if filter.Scope == "docker" && (len(filter.Images) > 0 || filter.Host != "" || len(filter.Digests) > 0) {
		return filter, 0, false, errors.New("scope=docker 不能与 image / host / digest 同时使用（避免语义歧义），请分开调用")
	}
	if len(filter.Images) == 0 && len(filter.Digests) == 0 && filter.Scope != "docker" {
		return filter, 0, false, errors.New("至少需要提供 image、digest 或 scope=docker 之一（只提供 host 或无参数无法确定删除范围，已拒绝）")
	}
	// limit：仅 GET 列表使用，默认 200、上限 1000（超过按上限截断）
	limit := adminDefaultLimit
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n <= 0 {
			return filter, 0, false, errors.New("limit 必须为正整数（默认 200，上限 1000），收到 " + strconv.Quote(raw))
		}
		if n > adminMaxLimit {
			n = adminMaxLimit
		}
		limit = n
	}
	// dry_run：DELETE 可选预演（true 只查询不删除）；GET 恒为 true。
	// 按参数「是否存在」判断（空值也算传了参数），仅接受严格 true / false（容忍大小写
	// 与首尾空白）；空值、重复传参、其他值一律 400，避免裸参数/空值被静默当成 false 真实删除。
	dryRun := false
	if dryVals, hasDryRun := q["dry_run"]; hasDryRun {
		if len(dryVals) != 1 {
			return filter, 0, false, errors.New("dry_run 参数只能传递一次（仅支持 true / false）")
		}
		raw := strings.TrimSpace(dryVals[0])
		if raw == "" {
			return filter, 0, false, errors.New("dry_run 参数不能为空，仅支持 true / false")
		}
		switch strings.ToLower(raw) {
		case "true":
			dryRun = true
		case "false":
			dryRun = false
		default:
			return filter, 0, false, errors.New("dry_run 仅支持 true / false，收到 " + strconv.Quote(dryVals[0]))
		}
	}
	if r.Method == http.MethodGet {
		dryRun = true
	}
	// //////////////////  校验参数  end  ////////////////////////////////////////////////
	return filter, limit, dryRun, nil
}

// isValidAdminDigest 校验 digest 格式：sha256: + 64 位十六进制（容忍大写字母）。
func isValidAdminDigest(d string) bool {
	const prefixLen = len("sha256:")
	if len(d) != prefixLen+64 {
		return false
	}
	if !strings.EqualFold(d[:prefixLen], "sha256:") {
		return false
	}
	for i := prefixLen; i < len(d); i++ {
		c := d[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			continue
		}
		return false
	}
	return true
}

// adminStringInSlice 判断字符串是否在切片中（精确匹配）。
func adminStringInSlice(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

// adminDigestInSlice 判断 digest 是否在归一化列表中（大小写不敏感比较）。
func adminDigestInSlice(list []string, v string) bool {
	for _, s := range list {
		if strings.EqualFold(s, v) {
			return true
		}
	}
	return false
}

// echo 返回回显筛选条件（空列表保持空数组而非 null）。
func (f adminDockerFilter) echo() adminFiltersEcho {
	images := make([]string, len(f.Images))
	copy(images, f.Images)
	digests := make([]string, len(f.Digests))
	copy(digests, f.Digests)
	return adminFiltersEcho{Images: images, Host: f.Host, Digests: digests, Scope: f.Scope}
}

// isDockerPathTarget 判断路径目标是否属于 Docker Registry API 路径（v2/ 或 /v2/ 开头）。
func isDockerPathTarget(target string) bool {
	t := stripTargetQuery(target)
	return strings.HasPrefix(t, "v2/") || strings.HasPrefix(t, "/v2/")
}

// dockerEndpointFields 从缓存目标元信息解析镜像仓库名与 digest（仅 Docker 路径目标）：
//   - blob 目标 v2/<name>/blobs/<digest>：返回 name 与 blob digest；
//   - manifest 目标 v2/<name>/manifests/<ref>：返回 name，ref 为 digest 形态时返回该 digest；
//   - 其余目标（非 docker 路径、无法解析）返回空串。
func dockerEndpointFields(targetKind, target string) (image, digest string) {
	if targetKind != cache.TargetKindPath || !isDockerPathTarget(target) {
		return "", ""
	}
	if name, d, ok := parseDockerBlobNameDigest(target); ok {
		return name, d
	}
	if name, ref, ok := parseDockerManifestTarget(target); ok {
		if isValidAdminDigest(ref) {
			return name, ref
		}
		return name, ""
	}
	return "", ""
}

// matchDockerTarget 判断一条带目标元信息的缓存产物是否命中筛选条件：
// 仅路径目标且属于 Docker Registry API（v2/ 或 /v2/ 开头）的条目参与匹配；
// scope=docker 匹配全部 Docker 路径目标；否则按 images（OR）、host（大小写不敏感精确）、
// digests（OR，大小写不敏感）组合为 AND 关系。非 Docker（完整 URL / 其它路径）一律不匹配。
func matchDockerTarget(f adminDockerFilter, targetKind, host, target string) bool {
	if targetKind != cache.TargetKindPath || !isDockerPathTarget(target) {
		return false
	}
	if f.Scope == "docker" {
		return true
	}
	image, digest := dockerEndpointFields(targetKind, target)
	if len(f.Images) > 0 {
		if image == "" || !adminStringInSlice(f.Images, image) {
			return false
		}
	}
	if f.Host != "" {
		if host == "" || !strings.EqualFold(host, f.Host) {
			return false
		}
	}
	if len(f.Digests) > 0 {
		if digest == "" || !adminDigestInSlice(f.Digests, digest) {
			return false
		}
	}
	return true
}

// adminTimePtr 把时刻格式化为 RFC3339 UTC 字符串指针（零值返回 nil → JSON null）。
func adminTimePtr(t time.Time) *string {
	if t.IsZero() || t.Unix() <= 0 {
		return nil
	}
	v := t.UTC().Format(time.RFC3339)
	return &v
}

// adminExpiresPtr 计算过期时刻字符串指针（TTL<=0 表示永不过期返回 nil → JSON null）。
func adminExpiresPtr(storedAt time.Time, ttl time.Duration) *string {
	if ttl <= 0 || storedAt.IsZero() || storedAt.Unix() <= 0 {
		return nil
	}
	return adminTimePtr(storedAt.Add(ttl))
}

// adminDeleteTarget 待删除项（缓存实例 + 缓存键）。
type adminDeleteTarget struct {
	// disk 该目录对应的缓存实例（与管理命令扫描/写侧同一实例，共享半截锁与写状态）。
	disk *cache.Cache
	// key 待删除的缓存键。
	key string
}

// adminPartIsLegacy 判断半截文件是否属于无法归属的 legacy（无元数据 / 元数据读取失败 /
// 元数据目标字段全空）。
func adminPartIsLegacy(p cache.PartInfo) bool {
	return !p.HasMeta || p.MetaErr != nil ||
		(p.Meta.TargetKind == "" && p.Meta.Host == "" && p.Meta.Target == "")
}

// handleAdminDockerCache 处理 GET / DELETE /_proxy-cache/admin/v1/docker-cache：
// 解析校验参数 -> 逐目录扫描（只读元信息）统计与收集待删 key -> DELETE 执行原子删除 ->
// 输出 JSON 与汇总日志（不记录令牌）。
func (s *Server) handleAdminDockerCache(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	// //////////////////  校验参数  start  ////////////////////////////////////////////////
	filter, limit, dryRun, err := parseAdminDockerQuery(r)
	if err != nil {
		s.writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	}
	isDelete := r.Method == http.MethodDelete
	wantItems := !isDelete || dryRun
	// //////////////////  校验参数  end  //////////////////////////////////////////////////

	// //////////////////  准备数据  start  ////////////////////////////////////////////////
	resp := adminDockerCacheResponse{
		OK:      true,
		DryRun:  dryRun,
		Filters: filter.echo(),
	}
	if isDelete {
		resp.Deleted = &adminDeleted{}
	}
	var items []adminItem
	if wantItems {
		items = make([]adminItem, 0)
	}
	var itemErrors []adminItemError
	var toDelete []adminDeleteTarget
	// addErr 统一登记失败项并自增 skipped.failed（保证 failed 与 errors 条数一致：
	// acquire / scan / delete_key 各类失败都计入）。
	addErr := func(dir, key, step string, cause error) {
		resp.Skipped.Failed++
		itemErrors = append(itemErrors, adminItemError{Dir: dir, Key: key, Step: step, Error: cause.Error()})
	}

	dirsMap := s.cfg.ActiveCacheDirs()
	dirs := make([]string, 0, len(dirsMap))
	for dir := range dirsMap {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	// //////////////////  准备数据  end  //////////////////////////////////////////////////

	// //////////////////  扫描各缓存目录并匹配  start  ////////////////////////////////////////////////
	for _, dir := range dirs {
		// 取缓存实例：优先通过 Manager Acquire 复用启动时同一实例（共享 PartLock/写状态）；
		// Manager 为 nil（测试手工构造 Server / 未启用缓存）时退回临时实例扫描该目录。
		var disk *cache.Cache
		var aerr error
		if s.caches != nil {
			disk, aerr = s.caches.Acquire(dir, dirsMap[dir])
		} else {
			disk, aerr = cache.New(dir)
		}
		if aerr != nil {
			s.log.Warn("管理命令获取缓存实例失败", "dir", dir, "err", aerr)
			addErr(dir, "", "acquire", aerr)
			continue
		}
		resp.Scanned.Dirs++

		// 正式条目与半截文件先收集（只读元信息，不读响应体），再按缓存键聚合做
		// key 级匹配判定：同一 key 任一产物命中筛选即整 key 原子删除全部产物。
		var entryInfos []cache.EntryInfo
		var partInfos []cache.PartInfo
		if serr := disk.ScanEntries(func(info cache.EntryInfo) bool {
			resp.Scanned.Files++
			entryInfos = append(entryInfos, info)
			return true
		}); serr != nil {
			s.log.Warn("管理命令扫描缓存条目失败", "dir", dir, "err", serr)
			addErr(dir, "", "scan_entries", serr)
		}
		if serr := disk.ScanParts(func(p cache.PartInfo) bool {
			if p.HasPart {
				resp.Scanned.Files++
			}
			if p.HasMeta {
				resp.Scanned.Files++
			}
			partInfos = append(partInfos, p)
			return true
		}); serr != nil {
			s.log.Warn("管理命令扫描半截文件失败", "dir", dir, "err", serr)
			addErr(dir, "", "scan_parts", serr)
		}

		entryByKey := make(map[string]cache.EntryInfo, len(entryInfos))
		for _, info := range entryInfos {
			entryByKey[info.Key] = info
		}
		partByKey := make(map[string]cache.PartInfo, len(partInfos))
		for _, p := range partInfos {
			partByKey[p.Key] = p
		}
		keySet := make(map[string]struct{}, len(entryByKey)+len(partByKey))
		for key := range entryByKey {
			keySet[key] = struct{}{}
		}
		for key := range partByKey {
			keySet[key] = struct{}{}
		}
		keys := make([]string, 0, len(keySet))
		for key := range keySet {
			keys = append(keys, key)
		}
		sort.Strings(keys)

		dirKeys := make(map[string]struct{})
		for _, key := range keys {
			info, hasEntry := entryByKey[key]
			part, hasPartInfo := partByKey[key]
			entryLegacy := hasEntry && info.TargetKind == ""
			partLegacy := hasPartInfo && adminPartIsLegacy(part)
			entryMatched := hasEntry && !entryLegacy &&
				matchDockerTarget(filter, info.TargetKind, info.Host, info.Target)
			partMatched := hasPartInfo && !partLegacy &&
				matchDockerTarget(filter, part.Meta.TargetKind, part.Meta.Host, part.Meta.Target)
			if !entryMatched && !partMatched {
				// 该 key 未命中筛选：只有未命中 key 的 legacy 产物才计入跳过（不删除）
				if entryLegacy {
					resp.Skipped.LegacyUntaggedEntries++
				}
				if partLegacy {
					resp.Skipped.LegacyUntaggedParts++
				}
				continue
			}
			// key 一旦命中即按 key 级原子删除其全部产物（同 key 的 legacy 产物也一并
			// 删除并计入 matched/deleted，不再计入 skipped legacy）。
			if hasEntry {
				resp.Matched.Entries++
				resp.Matched.Bytes += info.Size
				if wantItems && len(items) < limit {
					image, digest := dockerEndpointFields(info.TargetKind, info.Target)
					items = append(items, adminItem{
						Key:        info.Key,
						Kind:       "entry",
						File:       info.Path,
						TargetKind: info.TargetKind,
						Host:       info.Host,
						Target:     info.Target,
						Image:      image,
						Digest:     digest,
						SizeBytes:  info.Size,
						StoredAt:   adminTimePtr(info.StoredAt),
						ExpiresAt:  adminExpiresPtr(info.StoredAt, info.TTL),
					})
				}
			}
			if hasPartInfo {
				m := part.Meta
				image, digest := dockerEndpointFields(m.TargetKind, m.Target)
				var stored *string
				if part.HasMeta && m.UpdatedAt > 0 {
					stored = adminTimePtr(time.Unix(m.UpdatedAt, 0))
				}
				if part.HasPart {
					resp.Matched.PartFiles++
					resp.Matched.Bytes += part.PartSize
					if wantItems && len(items) < limit {
						items = append(items, adminItem{
							Key:        part.Key,
							Kind:       "part",
							File:       disk.PartPath(part.Key),
							TargetKind: m.TargetKind,
							Host:       m.Host,
							Target:     m.Target,
							Image:      image,
							Digest:     digest,
							SizeBytes:  part.PartSize,
							StoredAt:   stored,
							ExpiresAt:  nil,
						})
					}
				}
				if part.HasMeta {
					resp.Matched.PartMetaFiles++
					if wantItems && len(items) < limit {
						var metaSize int64
						if st, serr := os.Stat(disk.PartMetaPath(part.Key)); serr == nil {
							metaSize = st.Size()
						}
						items = append(items, adminItem{
							Key:        part.Key,
							Kind:       "partmeta",
							File:       disk.PartMetaPath(part.Key),
							TargetKind: m.TargetKind,
							Host:       m.Host,
							Target:     m.Target,
							Image:      image,
							Digest:     digest,
							SizeBytes:  metaSize,
							StoredAt:   stored,
							ExpiresAt:  nil,
						})
					}
				}
			}
			dirKeys[key] = struct{}{}
		}

		// 收集待删除 key（按 key 字典序稳定执行，单 key 原子删除条目 + 半截 + 半截元数据）
		if isDelete && !dryRun {
			deleteKeys := make([]string, 0, len(dirKeys))
			for key := range dirKeys {
				deleteKeys = append(deleteKeys, key)
			}
			sort.Strings(deleteKeys)
			for _, key := range deleteKeys {
				toDelete = append(toDelete, adminDeleteTarget{disk: disk, key: key})
			}
		}
	}
	// //////////////////  扫描各缓存目录并匹配  end  ////////////////////////////////////////////////

	// //////////////////  执行删除  start  ////////////////////////////////////////////////
	if isDelete && !dryRun {
		for _, dt := range toDelete {
			outcome := dt.disk.DeleteKey(dt.key)
			if outcome.EntryDeleted {
				resp.Deleted.Entries++
			}
			if outcome.PartDeleted {
				resp.Deleted.PartFiles++
			}
			if outcome.PartMetaDeleted {
				resp.Deleted.PartMetaFiles++
			}
			resp.Deleted.Bytes += outcome.Bytes
			if outcome.Err != nil {
				s.log.Error("管理命令删除缓存文件失败",
					"dir", dt.disk.Dir(), "key", dt.key, "file", dt.disk.FilePath(dt.key),
					"step", "delete_key", "err", outcome.Err)
				addErr(dt.disk.Dir(), dt.key, "delete_key", outcome.Err)
			}
		}
	}
	// //////////////////  执行删除  end  //////////////////////////////////////////////////

	// //////////////////  返回整理  start  ////////////////////////////////////////////////
	if len(itemErrors) > 0 {
		resp.OK = false
		resp.Errors = itemErrors
	}
	if wantItems {
		resp.Items = &items
	}
	resp.DurationMS = time.Since(start).Milliseconds()
	// 汇总日志：不输出任何令牌/Authorization 内容
	skippedLegacy := resp.Skipped.LegacyUntaggedEntries + resp.Skipped.LegacyUntaggedParts
	deleted := adminDeleted{}
	if resp.Deleted != nil {
		deleted = *resp.Deleted
	}
	logMsg := "管理命令查询 docker 缓存完成"
	if isDelete {
		logMsg = "管理命令删除 docker 缓存完成"
	}
	s.log.Info(logMsg,
		"admin", "docker-cache", "remote", r.RemoteAddr,
		"dry_run", dryRun,
		"images", filter.Images, "digests", filter.Digests,
		"host_filter", filter.Host, "scope", filter.Scope,
		"scanned_dirs", resp.Scanned.Dirs, "scanned_files", resp.Scanned.Files,
		"matched_entries", resp.Matched.Entries,
		"matched_parts", resp.Matched.PartFiles,
		"matched_partmeta", resp.Matched.PartMetaFiles,
		"deleted_entries", deleted.Entries,
		"deleted_parts", deleted.PartFiles,
		"deleted_partmeta", deleted.PartMetaFiles,
		"deleted_bytes", deleted.Bytes,
		"skipped_legacy", skippedLegacy,
		"error_count", len(itemErrors),
		"duration_ms", resp.DurationMS,
	)
	status := http.StatusOK
	if !resp.OK {
		status = http.StatusInternalServerError
	}
	s.writeAdminJSON(w, status, resp)
	// //////////////////  返回整理  end  //////////////////////////////////////////////////
}

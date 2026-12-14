package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	gdrive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
)

const (
	folderMimeType = "application/vnd.google-apps.folder"
	rootFolderName = "madcap"
	liveFolderName = "live"
	parFolderName  = "parallel"

	propCapID     = "madcap_cap_id"
	propRelPath   = "madcap_rel_path"
	propHash      = "madcap_hash"
	propOrigPath  = "madcap_orig_path"
	propOrigName  = "madcap_orig_name"
	propExpiresAt = "madcap_expires_at"
	propDeletedAt = "madcap_deleted_at"

	// Keep Drive resumable upload chunk buffer small (512 KiB, multiple of 256 KiB)
	// instead of googleapi's 16 MiB default to cap RAM during uploads.
	uploadChunkSize   = 512 * 1024
	downloadChunkSize = 32 * 1024
)

// CapFolders contains the Drive folder IDs created for a Cap.
type CapFolders struct {
	RootID     string
	CapID      string
	LiveID     string
	ParallelID string
}

// ParallelItem represents a soft-deleted file stored inside madcap/<id>/parallel/.
type ParallelItem struct {
	FileID      string
	DriveName   string
	OrigRelPath string
	Size        int64
	Hash        string
	ExpiresAt   time.Time
	DeletedAt   time.Time
}

// RemoteCap represents a Cap folder found under madcap/ in Google Drive.
type RemoteCap struct {
	ID       string
	FolderID string
}

// RemoteFile represents a live file stored inside madcap/<id>/live/ in Google Drive.
type RemoteFile struct {
	FileID  string
	RelPath string
	Size    int64
	Hash    string
	Mtime   int64
}

// TransferProgressFunc receives cumulative bytes transferred and total size during upload/download.
type TransferProgressFunc func(bytesDone, bytesTotal int64)

type progressCtxKey struct{}

// WithTransferProgress attaches a live byte-progress callback to ctx for UploadFile/DownloadFile.
func WithTransferProgress(ctx context.Context, fn TransferProgressFunc) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, progressCtxKey{}, fn)
}

func progressFromContext(ctx context.Context) TransferProgressFunc {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(progressCtxKey{}).(TransferProgressFunc)
	return fn
}

type progressReader struct {
	r          io.Reader
	total      int64
	read       int64
	fn         TransferProgressFunc
	lastReport time.Time
}

func (p *progressReader) Read(buf []byte) (int, error) {
	n, err := p.r.Read(buf)
	if n > 0 {
		p.read += int64(n)
		if p.fn != nil {
			now := time.Now()
			if now.Sub(p.lastReport) >= 100*time.Millisecond || err == io.EOF || (p.total > 0 && p.read >= p.total) {
				p.lastReport = now
				p.fn(p.read, p.total)
			}
		}
	} else if err == io.EOF && p.fn != nil {
		p.fn(p.read, p.total)
	}
	return n, err
}

// Storage defines the Drive operations needed by watcher and CLI commands (enables mocking in tests).
type Storage interface {
	EnsureCapFolders(ctx context.Context, capID string) (CapFolders, error)
	FindCapFolders(ctx context.Context, capID string) (*CapFolders, error)
	ListRemoteCaps(ctx context.Context) ([]RemoteCap, error)
	ListLiveFiles(ctx context.Context, liveFolderID string) ([]RemoteFile, error)
	TrashCapFolder(ctx context.Context, capID, capFolderID string) (bool, error)
	UploadFile(ctx context.Context, capID, liveFolderID, existingFileID, relPath, localPath, blake3Hash string) (string, error)
	DownloadFile(ctx context.Context, fileID, destPath string) error
	MoveToParallel(ctx context.Context, fileID, parallelFolderID, relPath string, ttlDays int) error
	ListParallel(ctx context.Context, parallelFolderID string) ([]ParallelItem, error)
	RestoreFromParallel(ctx context.Context, fileID, liveFolderID, origRelPath string) error
	CleanupExpiredParallel(ctx context.Context, parallelFolderID string, now time.Time) (int, error)
}

// Client wraps Google Drive API v3 for madcap sync operations.
type Client struct {
	svc         *gdrive.Service
	mu          sync.Mutex
	folderCache map[string]string
}

var _ Storage = (*Client)(nil)

// EnsureCapFolders guarantees the Drive hierarchy: madcap/<capID>/{live,parallel}.
func (c *Client) EnsureCapFolders(ctx context.Context, capID string) (CapFolders, error) {
	rootID, err := c.ensureFolder(ctx, rootFolderName, "root")
	if err != nil {
		return CapFolders{}, fmt.Errorf("ensure drive root folder %q: %w", rootFolderName, err)
	}
	capFolderID, err := c.ensureFolder(ctx, capID, rootID)
	if err != nil {
		return CapFolders{}, fmt.Errorf("ensure drive cap folder %q: %w", capID, err)
	}
	liveID, err := c.ensureFolder(ctx, liveFolderName, capFolderID)
	if err != nil {
		return CapFolders{}, fmt.Errorf("ensure drive live folder: %w", err)
	}
	parallelID, err := c.ensureFolder(ctx, parFolderName, capFolderID)
	if err != nil {
		return CapFolders{}, fmt.Errorf("ensure drive parallel folder: %w", err)
	}
	return CapFolders{
		RootID:     rootID,
		CapID:      capFolderID,
		LiveID:     liveID,
		ParallelID: parallelID,
	}, nil
}

// FindCapFolders locates madcap/<capID>/live (and optional parallel/) without creating folders.
// Returns (nil, nil) if the remote Cap or its live/ folder does not exist.
func (c *Client) FindCapFolders(ctx context.Context, capID string) (*CapFolders, error) {
	rootID, err := c.findFolder(ctx, rootFolderName, "root")
	if err != nil {
		return nil, fmt.Errorf("locate drive root folder %q: %w", rootFolderName, err)
	}
	if rootID == "" {
		return nil, nil
	}
	capFolderID, err := c.findFolder(ctx, capID, rootID)
	if err != nil {
		return nil, fmt.Errorf("locate drive cap folder %q: %w", capID, err)
	}
	if capFolderID == "" {
		return nil, nil
	}
	liveID, err := c.findFolder(ctx, liveFolderName, capFolderID)
	if err != nil {
		return nil, fmt.Errorf("locate drive live folder for %q: %w", capID, err)
	}
	if liveID == "" {
		return nil, nil
	}
	parallelID, err := c.findFolder(ctx, parFolderName, capFolderID)
	if err != nil {
		return nil, fmt.Errorf("locate drive parallel folder for %q: %w", capID, err)
	}
	return &CapFolders{
		RootID:     rootID,
		CapID:      capFolderID,
		LiveID:     liveID,
		ParallelID: parallelID,
	}, nil
}

// ListRemoteCaps lists all non-trashed Cap subfolders directly under madcap/ in Google Drive.
func (c *Client) ListRemoteCaps(ctx context.Context) ([]RemoteCap, error) {
	rootID, err := c.findFolder(ctx, rootFolderName, "root")
	if err != nil {
		return nil, fmt.Errorf("locate drive root folder %q: %w", rootFolderName, err)
	}
	if rootID == "" {
		return nil, nil
	}

	q := fmt.Sprintf(
		"mimeType = '%s' and '%s' in parents and trashed = false",
		folderMimeType,
		escapeDriveQuery(rootID),
	)
	var caps []RemoteCap
	pageToken := ""
	for {
		call := c.svc.Files.List().
			Context(ctx).
			Q(q).
			Fields("nextPageToken, files(id, name)").
			PageSize(200)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		res, err := call.Do()
		if err != nil {
			return nil, fmt.Errorf("list remote caps: %w", err)
		}
		for _, f := range res.Files {
			if strings.TrimSpace(f.Name) == "" {
				continue
			}
			caps = append(caps, RemoteCap{
				ID:       f.Name,
				FolderID: f.Id,
			})
		}
		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}
	sort.Slice(caps, func(i, j int) bool {
		return caps[i].ID < caps[j].ID
	})
	return caps, nil
}

// ListLiveFiles recursively lists all files inside madcap/<capID>/live/.
func (c *Client) ListLiveFiles(ctx context.Context, liveFolderID string) ([]RemoteFile, error) {
	type dirItem struct {
		folderID  string
		relPrefix string
	}
	queue := []dirItem{{folderID: liveFolderID, relPrefix: ""}}
	var result []RemoteFile

	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]

		q := fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQuery(curr.folderID))
		pageToken := ""
		for {
			call := c.svc.Files.List().
				Context(ctx).
				Q(q).
				Fields("nextPageToken, files(id, name, mimeType, size, modifiedTime, appProperties)").
				PageSize(200)
			if pageToken != "" {
				call = call.PageToken(pageToken)
			}
			res, err := call.Do()
			if err != nil {
				return nil, fmt.Errorf("list live folder %s: %w", curr.folderID, err)
			}
			for _, f := range res.Files {
				if f.Name == "" || f.Name == "." || f.Name == ".." {
					continue
				}
				relPath := f.Name
				if curr.relPrefix != "" {
					relPath = path.Join(curr.relPrefix, f.Name)
				}
				if f.MimeType == folderMimeType {
					queue = append(queue, dirItem{folderID: f.Id, relPrefix: relPath})
					continue
				}
				var mtime int64
				if f.ModifiedTime != "" {
					if t, err := time.Parse(time.RFC3339, f.ModifiedTime); err == nil {
						mtime = t.UnixNano()
					}
				}
				result = append(result, RemoteFile{
					FileID:  f.Id,
					RelPath: relPath,
					Size:    f.Size,
					Hash:    strings.TrimSpace(f.AppProperties[propHash]),
					Mtime:   mtime,
				})
			}
			if res.NextPageToken == "" {
				break
			}
			pageToken = res.NextPageToken
		}
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].RelPath < result[j].RelPath
	})
	return result, nil
}

// TrashCapFolder moves madcap/<capID> in Google Drive to Drive's Trash.
// If capFolderID is empty, it locates madcap/<capID> without creating missing folders.
// Returns (true, nil) if a remote folder was trashed, or (false, nil) if none existed.
func (c *Client) TrashCapFolder(ctx context.Context, capID, capFolderID string) (bool, error) {
	targetID := strings.TrimSpace(capFolderID)
	if targetID == "" {
		rootID, err := c.findFolder(ctx, rootFolderName, "root")
		if err != nil {
			return false, fmt.Errorf("locate drive root folder %q: %w", rootFolderName, err)
		}
		if rootID == "" {
			return false, nil
		}
		foundID, err := c.findFolder(ctx, capID, rootID)
		if err != nil {
			return false, fmt.Errorf("locate drive cap folder %q: %w", capID, err)
		}
		targetID = foundID
	}
	if targetID == "" {
		return false, nil
	}

	if _, err := c.svc.Files.Update(targetID, &gdrive.File{
		Trashed: true,
	}).Context(ctx).Fields("id, trashed").Do(); err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("trash drive cap folder %q (%s): %w", capID, targetID, err)
	}

	c.mu.Lock()
	for k, v := range c.folderCache {
		if v == targetID || strings.HasPrefix(k, targetID+"/") {
			delete(c.folderCache, k)
		}
	}
	c.mu.Unlock()
	return true, nil
}

func (c *Client) findFolder(ctx context.Context, name, parentID string) (string, error) {
	q := fmt.Sprintf(
		"mimeType = '%s' and name = '%s' and '%s' in parents and trashed = false",
		folderMimeType,
		escapeDriveQuery(name),
		escapeDriveQuery(parentID),
	)
	list, err := c.svc.Files.List().
		Context(ctx).
		Q(q).
		Fields("files(id, name)").
		PageSize(1).
		Do()
	if err != nil {
		return "", err
	}
	if len(list.Files) == 0 {
		return "", nil
	}
	return list.Files[0].Id, nil
}

func (c *Client) ensureFolder(ctx context.Context, name, parentID string) (string, error) {
	cacheKey := parentID + "/" + name
	c.mu.Lock()
	if id, ok := c.folderCache[cacheKey]; ok {
		c.mu.Unlock()
		return id, nil
	}
	c.mu.Unlock()

	q := fmt.Sprintf(
		"mimeType = '%s' and name = '%s' and '%s' in parents and trashed = false",
		folderMimeType,
		escapeDriveQuery(name),
		escapeDriveQuery(parentID),
	)
	list, err := c.svc.Files.List().
		Context(ctx).
		Q(q).
		Fields("files(id, name)").
		PageSize(1).
		Do()
	if err != nil {
		return "", err
	}
	if len(list.Files) > 0 {
		id := list.Files[0].Id
		c.mu.Lock()
		c.folderCache[cacheKey] = id
		c.mu.Unlock()
		return id, nil
	}

	meta := &gdrive.File{
		Name:     name,
		MimeType: folderMimeType,
	}
	if parentID != "" && parentID != "root" {
		meta.Parents = []string{parentID}
	}
	created, err := c.svc.Files.Create(meta).Context(ctx).Fields("id").Do()
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.folderCache[cacheKey] = created.Id
	c.mu.Unlock()
	return created.Id, nil
}

// ensureSubpath ensures nested folders inside baseFolderID for relDir (slash-separated).
func (c *Client) ensureSubpath(ctx context.Context, baseFolderID, relDir string) (string, error) {
	relDir = strings.Trim(path.Clean(filepath.ToSlash(relDir)), "/")
	if relDir == "" || relDir == "." {
		return baseFolderID, nil
	}
	currParent := baseFolderID
	for _, seg := range strings.Split(relDir, "/") {
		if seg == "" || seg == "." {
			continue
		}
		nextID, err := c.ensureFolder(ctx, seg, currParent)
		if err != nil {
			return "", fmt.Errorf("ensure drive folder %q: %w", seg, err)
		}
		currParent = nextID
	}
	return currParent, nil
}

// UploadFile creates or updates a file in Drive's live/ folder.
func (c *Client) UploadFile(
	ctx context.Context,
	capID, liveFolderID, existingFileID, relPath, localPath, blake3Hash string,
) (string, error) {
	relSlash := filepath.ToSlash(relPath)
	fileName := path.Base(relSlash)
	relDir := path.Dir(relSlash)

	props := map[string]string{
		propCapID:   capID,
		propRelPath: relSlash,
		propHash:    blake3Hash,
	}

	progressFn := progressFromContext(ctx)
	wrapMedia := func(f *os.File) io.Reader {
		if progressFn == nil {
			return f
		}
		var total int64
		if st, err := f.Stat(); err == nil {
			total = st.Size()
		}
		return &progressReader{r: f, total: total, fn: progressFn}
	}

	if existingFileID != "" {
		f, err := os.Open(localPath)
		if err != nil {
			return "", fmt.Errorf("open local file for update %s: %w", localPath, err)
		}
		updated, err := c.svc.Files.Update(existingFileID, &gdrive.File{
			Name:          fileName,
			AppProperties: props,
		}).Context(ctx).Media(wrapMedia(f), googleapi.ChunkSize(uploadChunkSize)).Fields("id").Do()
		_ = f.Close()
		if err == nil {
			return updated.Id, nil
		}
		if !isNotFound(err) {
			return "", fmt.Errorf("update drive file %s (%s): %w", existingFileID, relSlash, err)
		}
		// Fall through to create if the previous Drive file ID no longer exists.
	}

	parentID, err := c.ensureSubpath(ctx, liveFolderID, relDir)
	if err != nil {
		return "", err
	}

	// Check if a file with the same name already exists in parentID to avoid duplicates.
	existingInFolder, err := c.findFileInFolder(ctx, fileName, parentID)
	if err == nil && existingInFolder != "" {
		f, err := os.Open(localPath)
		if err != nil {
			return "", fmt.Errorf("open local file %s: %w", localPath, err)
		}
		defer f.Close()
		updated, err := c.svc.Files.Update(existingInFolder, &gdrive.File{
			Name:          fileName,
			AppProperties: props,
		}).Context(ctx).Media(wrapMedia(f), googleapi.ChunkSize(uploadChunkSize)).Fields("id").Do()
		if err != nil {
			return "", fmt.Errorf("update matched drive file %s: %w", relSlash, err)
		}
		return updated.Id, nil
	}

	f, err := os.Open(localPath)
	if err != nil {
		return "", fmt.Errorf("open local file for upload %s: %w", localPath, err)
	}
	defer f.Close()

	created, err := c.svc.Files.Create(&gdrive.File{
		Name:          fileName,
		Parents:       []string{parentID},
		AppProperties: props,
	}).Context(ctx).Media(wrapMedia(f), googleapi.ChunkSize(uploadChunkSize)).Fields("id").Do()
	if err != nil {
		return "", fmt.Errorf("create drive file %s: %w", relSlash, err)
	}
	return created.Id, nil
}

func (c *Client) findFileInFolder(ctx context.Context, name, parentID string) (string, error) {
	q := fmt.Sprintf(
		"mimeType != '%s' and name = '%s' and '%s' in parents and trashed = false",
		folderMimeType,
		escapeDriveQuery(name),
		escapeDriveQuery(parentID),
	)
	list, err := c.svc.Files.List().
		Context(ctx).
		Q(q).
		Fields("files(id)").
		PageSize(1).
		Do()
	if err != nil {
		return "", err
	}
	if len(list.Files) == 0 {
		return "", nil
	}
	return list.Files[0].Id, nil
}

// DownloadFile downloads a Drive file to destPath atomically.
func (c *Client) DownloadFile(ctx context.Context, fileID, destPath string) error {
	resp, err := c.svc.Files.Get(fileID).Context(ctx).Download()
	if err != nil {
		return fmt.Errorf("download drive file %s: %w", fileID, err)
	}
	defer resp.Body.Close()

	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create destination dir %s: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".mc.tmp.*")
	if err != nil {
		return fmt.Errorf("create temp download file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	var reader io.Reader = resp.Body
	if progressFn := progressFromContext(ctx); progressFn != nil {
		reader = &progressReader{r: resp.Body, total: resp.ContentLength, fn: progressFn}
	}

	buf := make([]byte, downloadChunkSize)
	if _, err := io.CopyBuffer(tmp, reader, buf); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write downloaded content: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		cleanup()
		return err
	}
	return nil
}

// MoveToParallel moves a file from live/ into parallel/ and stamps expiration metadata & prefix.
func (c *Client) MoveToParallel(ctx context.Context, fileID, parallelFolderID, relPath string, ttlDays int) error {
	if ttlDays <= 0 {
		ttlDays = 14
	}
	relSlash := filepath.ToSlash(relPath)
	origName := path.Base(relSlash)

	fileInfo, err := c.svc.Files.Get(fileID).
		Context(ctx).
		Fields("id, name, parents, appProperties").
		Do()
	if err != nil {
		if isNotFound(err) {
			return nil
		}
		return fmt.Errorf("inspect drive file %s before moving to parallel: %w", fileID, err)
	}

	now := time.Now().UTC()
	expiresAt := now.AddDate(0, 0, ttlDays)
	parallelName := fmt.Sprintf("exp-%s__%s", expiresAt.Format("2006-01-02"), origName)

	props := map[string]string{
		propOrigPath:  relSlash,
		propOrigName:  origName,
		propExpiresAt: expiresAt.Format(time.RFC3339),
		propDeletedAt: now.Format(time.RFC3339),
	}

	call := c.svc.Files.Update(fileID, &gdrive.File{
		Name:          parallelName,
		AppProperties: props,
	}).Context(ctx).AddParents(parallelFolderID)

	if len(fileInfo.Parents) > 0 {
		call = call.RemoveParents(strings.Join(fileInfo.Parents, ","))
	}
	if _, err := call.Fields("id, parents").Do(); err != nil {
		return fmt.Errorf("move drive file %s to parallel: %w", fileID, err)
	}
	return nil
}

// ListParallel lists all files currently held inside the Cap's parallel/ folder.
func (c *Client) ListParallel(ctx context.Context, parallelFolderID string) ([]ParallelItem, error) {
	q := fmt.Sprintf(
		"mimeType != '%s' and '%s' in parents and trashed = false",
		folderMimeType,
		escapeDriveQuery(parallelFolderID),
	)

	var items []ParallelItem
	pageToken := ""
	for {
		call := c.svc.Files.List().
			Context(ctx).
			Q(q).
			Fields("nextPageToken, files(id, name, size, modifiedTime, appProperties)").
			PageSize(200)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		res, err := call.Do()
		if err != nil {
			return nil, fmt.Errorf("list parallel folder: %w", err)
		}
		for _, f := range res.Files {
			item := ParallelItem{
				FileID:      f.Id,
				DriveName:   f.Name,
				Size:        f.Size,
				OrigRelPath: f.AppProperties[propOrigPath],
				Hash:        f.AppProperties[propHash],
			}
			if item.OrigRelPath == "" {
				item.OrigRelPath = stripParallelPrefix(f.Name)
			}
			if expStr := f.AppProperties[propExpiresAt]; expStr != "" {
				if t, err := time.Parse(time.RFC3339, expStr); err == nil {
					item.ExpiresAt = t
				}
			} else if t, ok := parseParallelPrefixDate(f.Name); ok {
				item.ExpiresAt = t
			}
			if delStr := f.AppProperties[propDeletedAt]; delStr != "" {
				if t, err := time.Parse(time.RFC3339, delStr); err == nil {
					item.DeletedAt = t
				}
			}
			items = append(items, item)
		}
		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}
	return items, nil
}

// RestoreFromParallel moves a file from parallel/ back to its original subpath inside live/.
func (c *Client) RestoreFromParallel(ctx context.Context, fileID, liveFolderID, origRelPath string) error {
	relSlash := filepath.ToSlash(origRelPath)
	fileName := path.Base(relSlash)
	relDir := path.Dir(relSlash)

	destParentID, err := c.ensureSubpath(ctx, liveFolderID, relDir)
	if err != nil {
		return err
	}

	fileInfo, err := c.svc.Files.Get(fileID).Context(ctx).Fields("id, parents").Do()
	if err != nil {
		return fmt.Errorf("get parallel file %s: %w", fileID, err)
	}

	props := map[string]string{
		propRelPath:   relSlash,
		propOrigPath:  "",
		propOrigName:  "",
		propExpiresAt: "",
		propDeletedAt: "",
	}
	call := c.svc.Files.Update(fileID, &gdrive.File{
		Name:          fileName,
		AppProperties: props,
	}).Context(ctx).AddParents(destParentID)
	if len(fileInfo.Parents) > 0 {
		call = call.RemoveParents(strings.Join(fileInfo.Parents, ","))
	}
	if _, err := call.Fields("id").Do(); err != nil {
		return fmt.Errorf("restore drive file %s to live: %w", fileID, err)
	}
	return nil
}

// CleanupExpiredParallel permanently deletes files in parallel/ whose expiration timestamp has passed.
func (c *Client) CleanupExpiredParallel(ctx context.Context, parallelFolderID string, now time.Time) (int, error) {
	items, err := c.ListParallel(ctx, parallelFolderID)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, item := range items {
		if !item.ExpiresAt.IsZero() && now.After(item.ExpiresAt) {
			if err := c.svc.Files.Delete(item.FileID).Context(ctx).Do(); err != nil {
				if isNotFound(err) {
					continue
				}
				return deleted, fmt.Errorf("delete expired parallel file %s (%s): %w", item.OrigRelPath, item.FileID, err)
			}
			deleted++
		}
	}
	return deleted, nil
}

func escapeDriveQuery(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}

func isNotFound(err error) bool {
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		return apiErr.Code == http.StatusNotFound
	}
	return false
}

func stripParallelPrefix(name string) string {
	if strings.HasPrefix(name, "exp-") {
		if idx := strings.Index(name, "__"); idx > 0 {
			return name[idx+2:]
		}
	}
	return name
}

func parseParallelPrefixDate(name string) (time.Time, bool) {
	if !strings.HasPrefix(name, "exp-") {
		return time.Time{}, false
	}
	idx := strings.Index(name, "__")
	if idx <= 4 {
		return time.Time{}, false
	}
	dateStr := name[4:idx]
	t, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		return time.Time{}, false
	}
	return t.Add(24 * time.Hour), true
}

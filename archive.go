package stratabox

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// PackDirToTarGz packs a local directory into a deterministic gzip-compressed
// tar archive (.tar.gz) with relative POSIX paths, preserving executable file
// modes, symlinks, and empty subdirectories.
func PackDirToTarGz(dirPath string) ([]byte, error) {
	if dirPath == "" {
		return nil, newInvalidArgumentError("directory path must not be empty")
	}
	info, err := os.Stat(dirPath)
	if err != nil {
		return nil, fmt.Errorf("stratabox: stat directory %q: %w", dirPath, err)
	}
	if !info.IsDir() {
		return nil, newInvalidArgumentError(fmt.Sprintf("path %q is not a directory", dirPath))
	}

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)

	if err := addDirRecursive(tw, dirPath, dirPath); err != nil {
		_ = tw.Close()
		_ = gw.Close()
		return nil, err
	}
	if err := tw.Close(); err != nil {
		_ = gw.Close()
		return nil, fmt.Errorf("stratabox: close tar writer: %w", err)
	}
	if err := gw.Close(); err != nil {
		return nil, fmt.Errorf("stratabox: close gzip writer: %w", err)
	}
	return buf.Bytes(), nil
}

func addDirRecursive(tw *tar.Writer, rootDir, currentDir string) error {
	entries, err := os.ReadDir(currentDir)
	if err != nil {
		return fmt.Errorf("stratabox: read directory %q: %w", currentDir, err)
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	for _, entry := range entries {
		fullPath := filepath.Join(currentDir, entry.Name())
		linfo, err := os.Lstat(fullPath)
		if err != nil {
			return fmt.Errorf("stratabox: lstat %q: %w", fullPath, err)
		}

		rel, err := filepath.Rel(rootDir, fullPath)
		if err != nil {
			return fmt.Errorf("stratabox: relative path for %q: %w", fullPath, err)
		}
		arcname := filepath.ToSlash(rel)

		var linkTarget string
		if linfo.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = os.Readlink(fullPath)
			if err != nil {
				return fmt.Errorf("stratabox: readlink %q: %w", fullPath, err)
			}
		}

		hdr, err := tar.FileInfoHeader(linfo, linkTarget)
		if err != nil {
			return fmt.Errorf("stratabox: tar header for %q: %w", fullPath, err)
		}
		if linfo.IsDir() && linfo.Mode()&os.ModeSymlink == 0 {
			hdr.Name = arcname + "/"
		} else {
			hdr.Name = arcname
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return fmt.Errorf("stratabox: write tar header %q: %w", arcname, err)
		}

		if linfo.Mode().IsRegular() {
			f, err := os.Open(fullPath)
			if err != nil {
				return fmt.Errorf("stratabox: open %q: %w", fullPath, err)
			}
			_, copyErr := io.Copy(tw, f)
			closeErr := f.Close()
			if copyErr != nil {
				return fmt.Errorf("stratabox: copy %q into tar: %w", fullPath, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("stratabox: close %q: %w", fullPath, closeErr)
			}
		} else if linfo.IsDir() && linfo.Mode()&os.ModeSymlink == 0 {
			if err := addDirRecursive(tw, rootDir, fullPath); err != nil {
				return err
			}
		}
	}

	return nil
}

type validatedTarEntry struct {
	name     string
	parts    []string
	mode     int64
	linkname string
	data     []byte
}

func normalizeTarMemberParts(name string) ([]string, error) {
	if strings.ContainsRune(name, '\x00') {
		return nil, newUnsafeArchiveError(fmt.Sprintf("unsafe NUL byte in tar member path: %q", name))
	}
	if strings.HasPrefix(name, "/") || strings.HasPrefix(name, "\\") || strings.ContainsRune(name, '\\') {
		return nil, newUnsafeArchiveError(fmt.Sprintf("unsafe absolute or backslash tar member path: %q", name))
	}
	if len(name) >= 2 && ((name[0] >= 'a' && name[0] <= 'z') || (name[0] >= 'A' && name[0] <= 'Z')) && name[1] == ':' {
		return nil, newUnsafeArchiveError(fmt.Sprintf("unsafe drive-prefixed tar member path: %q", name))
	}
	if path.IsAbs(name) {
		return nil, newUnsafeArchiveError(fmt.Sprintf("unsafe absolute tar member path: %q", name))
	}
	rawParts := strings.Split(name, "/")
	parts := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		if part == ".." {
			return nil, newUnsafeArchiveError(fmt.Sprintf("unsafe path traversal in tar member path: %q", name))
		}
		if part == "" || part == "." {
			continue
		}
		parts = append(parts, part)
	}
	return parts, nil
}

func isWithinRoot(root, candidate string) bool {
	rel, err := filepath.Rel(root, candidate)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return !filepath.IsAbs(rel)
}

func rejectExistingSymlinkAncestors(destRoot string, parts []string, includeLeaf, leafMustBeDir bool, label string) error {
	checkParts := parts
	if !includeLeaf && len(parts) > 0 {
		checkParts = parts[:len(parts)-1]
	}
	lastIdx := len(parts) - 1
	cur := destRoot
	for idx, part := range checkParts {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return newUnsafeArchiveError(fmt.Sprintf("cannot inspect tar destination component %q for %q: %v", part, label, err))
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return newUnsafeArchiveError(fmt.Sprintf("tar entry traverses pre-existing symlink component %q: %q", part, label))
		}
		isLeaf := idx == lastIdx
		if !fi.IsDir() && (!isLeaf || leafMustBeDir) {
			return newUnsafeArchiveError(fmt.Sprintf("tar entry parent component %q is not a directory: %q", part, label))
		}
	}
	return nil
}

func ensureSafeDir(destRoot string, dirParts []string, label string) (string, error) {
	cur := destRoot
	for _, part := range dirParts {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return "", newUnsafeArchiveError(fmt.Sprintf("tar entry traverses symlink component %q: %q", part, label))
			}
			if !fi.IsDir() {
				return "", newUnsafeArchiveError(fmt.Sprintf("tar entry parent component %q is not a directory: %q", part, label))
			}
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", newUnsafeArchiveError(fmt.Sprintf("tar entry parent component cannot be resolved safely: %q: %v", label, evalErr))
			}
			if !isWithinRoot(destRoot, resolved) {
				return "", newUnsafeArchiveError(fmt.Sprintf("tar entry escapes destination directory: %q", label))
			}
		} else if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.Mkdir(cur, 0o755); mkErr != nil {
				return "", fmt.Errorf("stratabox: mkdir %q: %w", cur, mkErr)
			}
		} else {
			return "", fmt.Errorf("stratabox: lstat %q: %w", cur, err)
		}
	}
	return cur, nil
}

func prepareSafeTarget(destRoot string, parts []string, label string) (string, error) {
	parent, err := ensureSafeDir(destRoot, parts[:len(parts)-1], label)
	if err != nil {
		return "", err
	}
	target := filepath.Join(parent, parts[len(parts)-1])
	if fi, err := os.Lstat(target); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		if rmErr := os.Remove(target); rmErr != nil {
			return "", fmt.Errorf("stratabox: remove existing symlink %q: %w", target, rmErr)
		}
	}
	return target, nil
}

// resolvePathFollowSymlinks resolves parts starting at destRoot while enforcing
// a hop limit to detect symlink cycles and chained symlink escapes.
func resolvePathFollowSymlinks(destRoot string, parts []string) (string, error) {
	const maxSymlinkHops = 40
	cur := destRoot
	queue := make([]string, len(parts))
	copy(queue, parts)
	hops := 0

	for len(queue) > 0 {
		comp := queue[0]
		queue = queue[1:]
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, comp)
		fi, err := os.Lstat(next)
		if err == nil && fi.Mode()&os.ModeSymlink != 0 {
			hops++
			if hops > maxSymlinkHops {
				return "", fmt.Errorf("symlink cycle detected (>%d hops)", maxSymlinkHops)
			}
			linkTarget, readErr := os.Readlink(next)
			if readErr != nil {
				return "", readErr
			}
			if strings.ContainsRune(linkTarget, '\x00') || strings.ContainsRune(linkTarget, '\\') {
				return "", fmt.Errorf("unsafe symlink target %q", linkTarget)
			}
			var linkParts []string
			if filepath.IsAbs(linkTarget) || strings.HasPrefix(linkTarget, "/") {
				cur = string(filepath.Separator)
				linkParts = strings.Split(strings.TrimLeft(linkTarget, "/"), "/")
			} else {
				linkParts = strings.Split(linkTarget, "/")
			}
			combined := make([]string, 0, len(linkParts)+len(queue))
			combined = append(combined, linkParts...)
			combined = append(combined, queue...)
			queue = combined
			continue
		}
		cur = next
	}
	return filepath.Clean(cur), nil
}

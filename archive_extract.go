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
	"strings"
)

// SafeExtractTarBytes extracts raw .tar or .tar.gz archive bytes into destDir.
//
// Extraction validates all archive members before writing to disk, rejecting
// path traversal (".."), absolute/backslash/NUL paths, FIFOs, device nodes,
// unsupported entry types, symlink ancestors, escaping hardlinks, and escaping
// or cyclic symlinks while masking file permissions to 0o777.
func SafeExtractTarBytes(archiveBytes []byte, destDir string) error {
	if strings.TrimSpace(destDir) == "" {
		return newInvalidArgumentError("destination directory must not be empty")
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return fmt.Errorf("stratabox: resolve destination directory %q: %w", destDir, err)
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return fmt.Errorf("stratabox: create destination directory %q: %w", absDest, err)
	}
	destRoot, err := filepath.EvalSymlinks(absDest)
	if err != nil {
		return fmt.Errorf("stratabox: canonicalize destination directory %q: %w", absDest, err)
	}

	var tarStream io.Reader = bytes.NewReader(archiveBytes)
	var gzReader *gzip.Reader
	if len(archiveBytes) >= 2 && archiveBytes[0] == 0x1f && archiveBytes[1] == 0x8b {
		gzReader, err = gzip.NewReader(bytes.NewReader(archiveBytes))
		if err != nil {
			return newInvalidArgumentError(fmt.Sprintf("invalid gzip archive: %v", err))
		}
		defer func() { _ = gzReader.Close() }()
		tarStream = gzReader
	}

	tr := tar.NewReader(tarStream)
	var (
		dirEntries  []validatedTarEntry
		fileEntries []validatedTarEntry
		linkEntries []validatedTarEntry
		symEntries  []validatedTarEntry
	)

	// Validate every archive member before writing to disk.
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return newInvalidArgumentError(fmt.Sprintf("invalid tar archive: %v", err))
		}

		if hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}

		parts, err := normalizeTarMemberParts(hdr.Name)
		if err != nil {
			return err
		}

		switch hdr.Typeflag {
		case tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
			return newUnsafeArchiveError(fmt.Sprintf("unsafe special file type in tar archive: %q", hdr.Name))
		}

		if len(parts) == 0 {
			if hdr.Typeflag == tar.TypeDir {
				continue
			}
			return newUnsafeArchiveError(fmt.Sprintf("invalid root tar member: %q", hdr.Name))
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			dirEntries = append(dirEntries, validatedTarEntry{
				name:  hdr.Name,
				parts: parts,
				mode:  hdr.Mode,
			})
		case tar.TypeReg, tar.TypeRegA:
			data, readErr := io.ReadAll(tr)
			if readErr != nil {
				return newInvalidArgumentError(fmt.Sprintf("read tar member %q: %v", hdr.Name, readErr))
			}
			fileEntries = append(fileEntries, validatedTarEntry{
				name:  hdr.Name,
				parts: parts,
				mode:  hdr.Mode,
				data:  data,
			})
		case tar.TypeLink:
			if strings.ContainsRune(hdr.Linkname, '\x00') || strings.ContainsRune(hdr.Linkname, '\\') {
				return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink target in tar archive: %q -> %q", hdr.Name, hdr.Linkname))
			}
			linkParts, lpErr := normalizeTarMemberParts(hdr.Linkname)
			if lpErr != nil {
				return lpErr
			}
			if len(linkParts) == 0 {
				return newUnsafeArchiveError(fmt.Sprintf("unsafe empty hardlink target in tar archive: %q", hdr.Name))
			}
			linkEntries = append(linkEntries, validatedTarEntry{
				name:     hdr.Name,
				parts:    parts,
				mode:     hdr.Mode,
				linkname: hdr.Linkname,
			})
		case tar.TypeSymlink:
			linkname := hdr.Linkname
			if strings.ContainsRune(linkname, '\x00') || strings.ContainsRune(linkname, '\\') {
				return newUnsafeArchiveError(fmt.Sprintf("unsafe symlink target in tar archive: %q -> %q", hdr.Name, linkname))
			}
			if strings.HasPrefix(linkname, "/") || path.IsAbs(linkname) {
				return newUnsafeArchiveError(fmt.Sprintf("unsafe absolute symlink target in tar archive: %q -> %q", hdr.Name, linkname))
			}
			parentRel := ""
			if len(parts) > 1 {
				parentRel = path.Join(parts[:len(parts)-1]...)
			}
			combined := linkname
			if parentRel != "" {
				combined = path.Join(parentRel, linkname)
			}
			combined = path.Clean(combined)
			if combined == ".." || strings.HasPrefix(combined, "../") || strings.HasPrefix(combined, "/") {
				return newUnsafeArchiveError(fmt.Sprintf("unsafe symlink escape in tar archive: %q -> %q", hdr.Name, linkname))
			}
			symEntries = append(symEntries, validatedTarEntry{
				name:     hdr.Name,
				parts:    parts,
				mode:     hdr.Mode,
				linkname: linkname,
			})
		default:
			return newUnsafeArchiveError(fmt.Sprintf("unsupported tar member type %q for %q", hdr.Typeflag, hdr.Name))
		}
	}

	archiveSymlinks := make(map[string]struct{}, len(symEntries))
	for _, entry := range symEntries {
		archiveSymlinks[path.Join(entry.parts...)] = struct{}{}
	}
	archiveDirs := make(map[string]struct{}, len(dirEntries))
	for _, entry := range dirEntries {
		archiveDirs[path.Join(entry.parts...)] = struct{}{}
	}
	checkArchiveSymlinkAncestors := func(parts []string, includeLeaf bool, label string) error {
		limit := len(parts) - 1
		if includeLeaf {
			limit = len(parts)
		}
		for i := 1; i <= limit; i++ {
			prefix := path.Join(parts[:i]...)
			if _, isSym := archiveSymlinks[prefix]; isSym {
				return newUnsafeArchiveError(fmt.Sprintf("tar entry traverses archive symlink %q: %q", prefix, label))
			}
		}
		return nil
	}
	for _, entry := range dirEntries {
		if err := checkArchiveSymlinkAncestors(entry.parts, true, entry.name); err != nil {
			return err
		}
	}
	for _, list := range [][]validatedTarEntry{fileEntries, linkEntries, symEntries} {
		for _, entry := range list {
			if err := checkArchiveSymlinkAncestors(entry.parts, false, entry.name); err != nil {
				return err
			}
		}
	}
	for _, entry := range linkEntries {
		linkParts, err := normalizeTarMemberParts(entry.linkname)
		if err != nil {
			return err
		}
		if err := checkArchiveSymlinkAncestors(linkParts, true, entry.linkname); err != nil {
			return err
		}
		if _, isDir := archiveDirs[path.Join(linkParts...)]; isDir {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink to directory in tar archive: %q -> %q", entry.name, entry.linkname))
		}
	}

	for _, entry := range dirEntries {
		if err := rejectExistingSymlinkAncestors(destRoot, entry.parts, true, true, entry.name); err != nil {
			return err
		}
	}
	for _, list := range [][]validatedTarEntry{fileEntries, linkEntries, symEntries} {
		for _, entry := range list {
			if err := rejectExistingSymlinkAncestors(destRoot, entry.parts, false, true, entry.name); err != nil {
				return err
			}
		}
	}
	for _, entry := range linkEntries {
		linkParts, err := normalizeTarMemberParts(entry.linkname)
		if err != nil {
			return err
		}
		if err := rejectExistingSymlinkAncestors(destRoot, linkParts, true, false, entry.linkname); err != nil {
			return err
		}
		if fi, statErr := os.Lstat(filepath.Join(append([]string{destRoot}, linkParts...)...)); statErr == nil && fi.IsDir() {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink to directory in tar archive: %q -> %q", entry.name, entry.linkname))
		}
	}

	for _, entry := range dirEntries {
		if _, err := ensureSafeDir(destRoot, entry.parts, entry.name); err != nil {
			return err
		}
	}

	for _, entry := range fileEntries {
		target, err := prepareSafeTarget(destRoot, entry.parts, entry.name)
		if err != nil {
			return err
		}
		safeMode := os.FileMode(entry.mode & 0o777)
		writeMode := safeMode
		if writeMode == 0 {
			writeMode = 0o644
		}
		if err := os.WriteFile(target, entry.data, writeMode); err != nil {
			return fmt.Errorf("stratabox: write extracted file %q: %w", target, err)
		}
		if safeMode != 0 {
			_ = os.Chmod(target, safeMode)
		}
	}

	for _, entry := range linkEntries {
		target, err := prepareSafeTarget(destRoot, entry.parts, entry.name)
		if err != nil {
			return err
		}
		linkParts, err := normalizeTarMemberParts(entry.linkname)
		if err != nil {
			return err
		}
		if err := rejectExistingSymlinkAncestors(destRoot, linkParts, true, false, entry.linkname); err != nil {
			return err
		}
		srcElems := append([]string{destRoot}, linkParts...)
		srcTarget := filepath.Join(srcElems...)
		srcInfo, err := os.Lstat(srcTarget)
		if err != nil {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink target in tar archive: %q -> %q: %v", entry.name, entry.linkname, err))
		}
		if srcInfo.Mode()&os.ModeSymlink != 0 {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink to symlink in tar archive: %q -> %q", entry.name, entry.linkname))
		}
		if srcInfo.IsDir() {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink to directory in tar archive: %q -> %q", entry.name, entry.linkname))
		}
		resolvedSrc, err := filepath.EvalSymlinks(srcTarget)
		if err != nil {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink target in tar archive: %q -> %q: %v", entry.name, entry.linkname, err))
		}
		if !isWithinRoot(destRoot, resolvedSrc) {
			return newUnsafeArchiveError(fmt.Sprintf("unsafe hardlink escape in tar archive: %q -> %q", entry.name, entry.linkname))
		}
		if _, err := os.Lstat(target); err == nil {
			if rmErr := os.Remove(target); rmErr != nil {
				return fmt.Errorf("stratabox: remove existing target %q: %w", target, rmErr)
			}
		}
		if err := os.Link(srcTarget, target); err != nil {
			return fmt.Errorf("stratabox: create hardlink %q -> %q: %w", target, srcTarget, err)
		}
	}

	type createdSymlink struct {
		entry  validatedTarEntry
		target string
	}
	created := make([]createdSymlink, 0, len(symEntries))
	cleanupSymlinks := func() {
		for _, item := range created {
			if fi, err := os.Lstat(item.target); err == nil && fi.Mode()&os.ModeSymlink != 0 {
				_ = os.Remove(item.target)
			}
		}
	}

	for _, entry := range symEntries {
		target, err := prepareSafeTarget(destRoot, entry.parts, entry.name)
		if err != nil {
			cleanupSymlinks()
			return err
		}
		if _, err := os.Lstat(target); err == nil {
			if rmErr := os.Remove(target); rmErr != nil {
				cleanupSymlinks()
				return fmt.Errorf("stratabox: remove existing target %q: %w", target, rmErr)
			}
		}
		if err := os.Symlink(entry.linkname, target); err != nil {
			cleanupSymlinks()
			return fmt.Errorf("stratabox: create symlink %q -> %q: %w", target, entry.linkname, err)
		}
		created = append(created, createdSymlink{entry: entry, target: target})
	}

	for _, item := range created {
		resolved, err := resolvePathFollowSymlinks(destRoot, item.entry.parts)
		if err != nil {
			cleanupSymlinks()
			return newUnsafeArchiveError(fmt.Sprintf("unsafe symlink cycle or unresolvable target in tar archive: %q -> %q: %v", item.entry.name, item.entry.linkname, err))
		}
		if !isWithinRoot(destRoot, resolved) {
			cleanupSymlinks()
			return newUnsafeArchiveError(fmt.Sprintf("unsafe chained symlink escape in tar archive: %q -> %q", item.entry.name, item.entry.linkname))
		}
	}

	return nil
}

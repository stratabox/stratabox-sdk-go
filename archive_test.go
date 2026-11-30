package stratabox

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

type tarSpecEntry struct {
	typeflag byte
	name     string
	linkname string
	data     []byte
	mode     int64
}

func buildTestTar(t *testing.T, gzipped bool, entries []tarSpecEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	var out io.Writer = &buf
	var gw *gzip.Writer
	if gzipped {
		gw = gzip.NewWriter(&buf)
		out = gw
	}
	tw := tar.NewWriter(out)
	for _, e := range entries {
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: e.typeflag,
			Mode:     e.mode,
			Linkname: e.linkname,
			Size:     int64(len(e.data)),
		}
		if e.typeflag != tar.TypeReg && e.typeflag != tar.TypeRegA {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %q: %v", e.name, err)
		}
		if (e.typeflag == tar.TypeReg || e.typeflag == tar.TypeRegA) && len(e.data) > 0 {
			if _, err := tw.Write(e.data); err != nil {
				t.Fatalf("write tar body %q: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if gw != nil {
		if err := gw.Close(); err != nil {
			t.Fatalf("close gzip: %v", err)
		}
	}
	return buf.Bytes()
}

func TestPackDirToTarGzPreservesModesSymlinksAndEmptyDirs(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "empty_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "hello.txt"), []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "bin", "run.sh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("hello.txt", filepath.Join(root, "link.txt")); err != nil {
		t.Fatal(err)
	}

	archive, err := PackDirToTarGz(root)
	if err != nil {
		t.Fatalf("PackDirToTarGz failed: %v", err)
	}

	gr, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	defer func() { _ = gr.Close() }()

	tr := tar.NewReader(gr)
	var names []string
	modes := map[string]int64{}
	links := map[string]string{}
	contents := map[string]string{}

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("tar.Next failed: %v", err)
		}
		names = append(names, hdr.Name)
		modes[hdr.Name] = hdr.Mode
		if hdr.Typeflag == tar.TypeSymlink {
			links[hdr.Name] = hdr.Linkname
		}
		if hdr.Typeflag == tar.TypeReg {
			raw, err := io.ReadAll(tr)
			if err != nil {
				t.Fatalf("read tar entry %q: %v", hdr.Name, err)
			}
			contents[hdr.Name] = string(raw)
		}
	}

	wantOrder := []string{"bin/", "bin/run.sh", "empty_dir/", "hello.txt", "link.txt"}
	if !reflect.DeepEqual(names, wantOrder) {
		t.Fatalf("tar entry order = %v, want %v", names, wantOrder)
	}
	if modes["bin/run.sh"]&0o111 == 0 {
		t.Fatalf("expected executable mode on bin/run.sh, got %o", modes["bin/run.sh"])
	}
	if links["link.txt"] != "hello.txt" {
		t.Fatalf("symlink target = %q, want %q", links["link.txt"], "hello.txt")
	}
	if contents["hello.txt"] != "hello world\n" {
		t.Fatalf("hello.txt content = %q", contents["hello.txt"])
	}
}

func TestPackDirToTarGzValidationErrors(t *testing.T) {
	t.Parallel()

	if _, err := PackDirToTarGz(""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty dir expected ErrInvalidArgument, got %v", err)
	}
	if _, err := PackDirToTarGz(filepath.Join(t.TempDir(), "does-not-exist")); err == nil {
		t.Fatalf("missing dir expected error, got nil")
	}
	filePath := filepath.Join(t.TempDir(), "file.txt")
	if err := os.WriteFile(filePath, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := PackDirToTarGz(filePath); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("regular file path expected ErrInvalidArgument, got %v", err)
	}
}

func TestSafeExtractTarBytesSupportsTarGzAndRawTarAndMasksMode(t *testing.T) {
	t.Parallel()

	entries := []tarSpecEntry{
		{typeflag: tar.TypeDir, name: "./", mode: 0o755},
		{typeflag: tar.TypeDir, name: "nested", mode: 0o755},
		{typeflag: tar.TypeReg, name: "nested/hello.txt", data: []byte("hello tar\n"), mode: 0o644},
		{typeflag: tar.TypeLink, name: "nested/hello_hard.txt", linkname: "nested/hello.txt", mode: 0o644},
		// Setuid bit must be masked away by 0o777.
		{typeflag: tar.TypeReg, name: "run.sh", data: []byte("#!/bin/sh\necho ok\n"), mode: 0o4755},
		{typeflag: tar.TypeSymlink, name: "link_to_hello.txt", linkname: "nested/hello.txt", mode: 0o777},
		{typeflag: tar.TypeSymlink, name: "dangling_inside.txt", linkname: "nested/future.txt", mode: 0o777},
	}

	for _, tc := range []struct {
		name    string
		gzipped bool
	}{
		{"targz", true},
		{"raw_tar", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			archive := buildTestTar(t, tc.gzipped, entries)
			dest := filepath.Join(t.TempDir(), "extracted")
			if err := SafeExtractTarBytes(archive, dest); err != nil {
				t.Fatalf("SafeExtractTarBytes failed: %v", err)
			}

			gotHello, err := os.ReadFile(filepath.Join(dest, "nested", "hello.txt"))
			if err != nil || string(gotHello) != "hello tar\n" {
				t.Fatalf("nested/hello.txt = %q, %v", gotHello, err)
			}
			gotHard, err := os.ReadFile(filepath.Join(dest, "nested", "hello_hard.txt"))
			if err != nil || string(gotHard) != "hello tar\n" {
				t.Fatalf("nested/hello_hard.txt = %q, %v", gotHard, err)
			}
			runInfo, err := os.Stat(filepath.Join(dest, "run.sh"))
			if err != nil {
				t.Fatalf("stat run.sh: %v", err)
			}
			if runInfo.Mode()&os.ModeSetuid != 0 {
				t.Fatalf("expected setuid bit masked off, mode=%v", runInfo.Mode())
			}
			if runInfo.Mode().Perm()&0o111 != 0o111 {
				t.Fatalf("expected executable bits preserved on run.sh, perm=%o", runInfo.Mode().Perm())
			}
			linkPath := filepath.Join(dest, "link_to_hello.txt")
			lfi, err := os.Lstat(linkPath)
			if err != nil || lfi.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("expected symlink at %s, lstat=%v err=%v", linkPath, lfi, err)
			}
			viaLink, err := os.ReadFile(linkPath)
			if err != nil || string(viaLink) != "hello tar\n" {
				t.Fatalf("read via symlink = %q, %v", viaLink, err)
			}
		})
	}
}

func TestSafeExtractTarBytesBlocksZipSlipSymlinkHardlinkAndSpecialFiles(t *testing.T) {
	t.Parallel()

	cases := []struct {
		label   string
		entries []tarSpecEntry
	}{
		{"dotdot_top", []tarSpecEntry{{typeflag: tar.TypeReg, name: "../escape.txt", data: []byte("pwn"), mode: 0o644}}},
		{"dotdot_nested", []tarSpecEntry{{typeflag: tar.TypeReg, name: "a/../../escape.txt", data: []byte("pwn"), mode: 0o644}}},
		{"abs_path", []tarSpecEntry{{typeflag: tar.TypeReg, name: "/etc/evil.txt", data: []byte("pwn"), mode: 0o644}}},
		{"backslash_path", []tarSpecEntry{{typeflag: tar.TypeReg, name: `a\..\escape.txt`, data: []byte("pwn"), mode: 0o644}}},
		{"windows_drive_prefix", []tarSpecEntry{{typeflag: tar.TypeReg, name: "C:foo/evil.txt", data: []byte("pwn"), mode: 0o644}}},
		{"abs_symlink", []tarSpecEntry{{typeflag: tar.TypeSymlink, name: "bad_link", linkname: "/etc/passwd", mode: 0o777}}},
		{"rel_symlink_escape", []tarSpecEntry{{typeflag: tar.TypeSymlink, name: "sub/bad_link", linkname: "../../outside.txt", mode: 0o777}}},
		{
			"archive_symlink_ancestor_file",
			[]tarSpecEntry{
				{typeflag: tar.TypeDir, name: "real", mode: 0o755},
				{typeflag: tar.TypeSymlink, name: "s", linkname: "real", mode: 0o777},
				{typeflag: tar.TypeReg, name: "s/pwn.txt", data: []byte("via-sym"), mode: 0o644},
			},
		},
		{
			"archive_symlink_ancestor_dir",
			[]tarSpecEntry{
				{typeflag: tar.TypeDir, name: "real", mode: 0o755},
				{typeflag: tar.TypeSymlink, name: "s", linkname: "real", mode: 0o777},
				{typeflag: tar.TypeDir, name: "s/nested", mode: 0o755},
			},
		},
		{
			"hardlink_to_archive_symlink",
			[]tarSpecEntry{
				{typeflag: tar.TypeReg, name: "ok.txt", data: []byte("ok"), mode: 0o644},
				{typeflag: tar.TypeSymlink, name: "s", linkname: "ok.txt", mode: 0o777},
				{typeflag: tar.TypeLink, name: "hl", linkname: "s", mode: 0o644},
			},
		},
		{
			"hardlink_to_archive_dir",
			[]tarSpecEntry{
				{typeflag: tar.TypeDir, name: "d", mode: 0o755},
				{typeflag: tar.TypeLink, name: "hl", linkname: "d", mode: 0o644},
			},
		},
		{
			"chained_symlink_escape",
			[]tarSpecEntry{
				{typeflag: tar.TypeDir, name: "sub", mode: 0o755},
				{typeflag: tar.TypeSymlink, name: "sub/y", linkname: "x/..", mode: 0o777},
				{typeflag: tar.TypeSymlink, name: "sub/x", linkname: "..", mode: 0o777},
			},
		},
		{
			"symlink_cycle",
			[]tarSpecEntry{
				{typeflag: tar.TypeSymlink, name: "a", linkname: "b", mode: 0o777},
				{typeflag: tar.TypeSymlink, name: "b", linkname: "a", mode: 0o777},
			},
		},
		{"hardlink_escape", []tarSpecEntry{{typeflag: tar.TypeLink, name: "hl", linkname: "../outside.txt", mode: 0o644}}},
		{"hardlink_abs", []tarSpecEntry{{typeflag: tar.TypeLink, name: "hl", linkname: "/etc/passwd", mode: 0o644}}},
		{
			"hardlink_to_missing_or_symlink",
			[]tarSpecEntry{
				{typeflag: tar.TypeLink, name: "hl", linkname: "does_not_exist.txt", mode: 0o644},
			},
		},
		{"fifo_special", []tarSpecEntry{{typeflag: tar.TypeFifo, name: "my_pipe", mode: 0o644}}},
		{"char_device", []tarSpecEntry{{typeflag: tar.TypeChar, name: "my_chr", mode: 0o644}}},
		{"block_device", []tarSpecEntry{{typeflag: tar.TypeBlock, name: "my_blk", mode: 0o644}}},
	}

	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			base := t.TempDir()
			dest := filepath.Join(base, "safe_"+tc.label)
			archive := buildTestTar(t, true, tc.entries)

			err := SafeExtractTarBytes(archive, dest)
			if err == nil {
				t.Fatalf("%s: expected unsafe archive error, got nil", tc.label)
			}
			if !errors.Is(err, ErrInvalidArgument) || !errors.Is(err, ErrUnsafeArchive) {
				t.Fatalf("%s: expected ErrInvalidArgument & ErrUnsafeArchive, got %v", tc.label, err)
			}
			if _, statErr := os.Lstat(filepath.Join(base, "escape.txt")); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("%s: escape.txt was created outside dest!", tc.label)
			}
			if tc.label == "archive_symlink_ancestor_file" ||
				tc.label == "archive_symlink_ancestor_dir" ||
				tc.label == "hardlink_to_archive_symlink" ||
				tc.label == "hardlink_to_archive_dir" ||
				tc.label == "windows_drive_prefix" {
				destEntries, readErr := os.ReadDir(dest)
				if readErr != nil {
					t.Fatalf("%s: read dest: %v", tc.label, readErr)
				}
				if len(destEntries) != 0 {
					t.Fatalf("%s: expected zero partial writes in dest, found %d entries", tc.label, len(destEntries))
				}
			}
			if tc.label == "symlink_cycle" || tc.label == "chained_symlink_escape" {
				if _, errA := os.Lstat(filepath.Join(dest, "a")); !errors.Is(errA, os.ErrNotExist) {
					t.Fatalf("%s: expected symlink 'a' cleaned up", tc.label)
				}
				if _, errY := os.Lstat(filepath.Join(dest, "sub", "y")); !errors.Is(errY, os.ErrNotExist) {
					t.Fatalf("%s: expected symlink 'sub/y' cleaned up", tc.label)
				}
			}
		})
	}
	// Direct check for NUL bytes (archive/tar.Writer refuses to encode NUL in headers).
	if _, err := normalizeTarMemberParts("bad\x00name.txt"); !errors.Is(err, ErrUnsafeArchive) || !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("NUL byte path expected ErrUnsafeArchive & ErrInvalidArgument, got %v", err)
	}
}

func TestSafeExtractTarBytesBlocksPreexistingSymlinkAncestorBeforeMkdir(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	outsideDir := filepath.Join(base, "outside")
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(base, "dest")
	if err := os.MkdirAll(dest, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(dest, "sub")); err != nil {
		t.Fatal(err)
	}

	archive := buildTestTar(t, true, []tarSpecEntry{
		{typeflag: tar.TypeReg, name: "sub/newdir/pwn.txt", data: []byte("escaped"), mode: 0o644},
	})

	err := SafeExtractTarBytes(archive, dest)
	if !errors.Is(err, ErrInvalidArgument) || !errors.Is(err, ErrUnsafeArchive) {
		t.Fatalf("expected ErrUnsafeArchive & ErrInvalidArgument, got %v", err)
	}

	entries, readErr := os.ReadDir(outsideDir)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("expected outsideDir empty, got %d entries", len(entries))
	}

	hardlinkArchive := buildTestTar(t, true, []tarSpecEntry{
		{typeflag: tar.TypeReg, name: "should_not_be_written.txt", data: []byte("no partial writes"), mode: 0o644},
		{typeflag: tar.TypeLink, name: "hl.txt", linkname: "sub/target.txt", mode: 0o644},
	})
	if err := SafeExtractTarBytes(hardlinkArchive, dest); !errors.Is(err, ErrUnsafeArchive) || !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("hardlink via pre-existing symlink ancestor expected ErrUnsafeArchive, got %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(dest, "should_not_be_written.txt")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("validation allowed partial write of should_not_be_written.txt")
	}

	realDirDest := filepath.Join(base, "dest_realdir")
	if err := os.MkdirAll(filepath.Join(realDirDest, "existing_dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	dirLinkArchive := buildTestTar(t, true, []tarSpecEntry{
		{typeflag: tar.TypeLink, name: "hl_dir", linkname: "existing_dir", mode: 0o644},
	})
	if err := SafeExtractTarBytes(dirLinkArchive, realDirDest); !errors.Is(err, ErrUnsafeArchive) {
		t.Fatalf("hardlink to pre-existing dir expected ErrUnsafeArchive, got %v", err)
	}
}

package media

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func ValidateCachedFile(cacheDir, mediaPath string) error {
	_, _, _, err := verifiedFile(cacheDir, mediaPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func RemoveCachedFile(cacheDir, mediaPath string) (bool, error) {
	root, target, _, err := verifiedFile(cacheDir, mediaPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := os.Remove(target); err != nil {
		return false, err
	}
	removeEmptyMediaParents(root, filepath.Dir(target))
	return true, nil
}

// VerifiedFile allows a symlink at the media root only. Descendants must
// be real directories ending in a regular file.
func VerifiedFile(base, mediaPath string) (string, os.FileInfo, error) {
	_, target, info, err := verifiedFile(base, mediaPath)
	return target, info, err
}

func verifiedFile(base, mediaPath string) (string, string, os.FileInfo, error) {
	if strings.TrimSpace(base) == "" {
		return "", "", nil, errors.New("media base dir is required")
	}
	target, err := LocalPath(base, mediaPath)
	if err != nil {
		return "", "", nil, err
	}
	mediaRoot := filepath.Join(base, cacheSubdir)
	relative, err := filepath.Rel(mediaRoot, target)
	if err != nil {
		return "", "", nil, err
	}
	root, err := ResolveRoot(mediaRoot)
	if err != nil {
		return "", "", nil, err
	}
	target = filepath.Join(root, relative)
	current := root
	parts := strings.Split(relative, string(filepath.Separator))
	for _, part := range parts[:len(parts)-1] {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return "", "", nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", "", nil, fmt.Errorf("unsafe media path component %q", current)
		}
	}
	info, err := os.Lstat(target)
	if err != nil {
		return "", "", nil, err
	}
	if !info.Mode().IsRegular() {
		return "", "", nil, fmt.Errorf("cached media %q is not a regular file", mediaPath)
	}
	return root, target, info, nil
}

func removeEmptyMediaParents(root, dir string) {
	for dir != root && dir != "." && dir != string(filepath.Separator) {
		if err := os.Remove(dir); err != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

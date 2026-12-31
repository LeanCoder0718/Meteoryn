//go:build !windows

package files

func openFileDialog(_, _ string) (string, bool) {
	return "", false
}

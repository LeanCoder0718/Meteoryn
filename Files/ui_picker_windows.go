//go:build windows

package files

import (
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf16"
	"unsafe"
)

var (
	comdlg32            = syscall.NewLazyDLL("comdlg32.dll")
	procGetOpenFileName = comdlg32.NewProc("GetOpenFileNameW")
)

type openFileNameW struct {
	lStructSize       uint32
	hwndOwner         uintptr
	hInstance         uintptr
	lpstrFilter       *uint16
	lpstrCustomFilter *uint16
	nMaxCustFilter    uint32
	nFilterIndex      uint32
	lpstrFile         *uint16
	nMaxFile          uint32
	lpstrFileTitle    *uint16
	nMaxFileTitle     uint32
	lpstrInitialDir   *uint16
	lpstrTitle        *uint16
	Flags             uint32
	nFileOffset       uint16
	nFileExtension    uint16
	lpstrDefExt       *uint16
	lCustData         uintptr
	lpfnHook          uintptr
	lpTemplateName    *uint16
	pvReserved        unsafe.Pointer
	dwReserved        uint32
	FlagsEx           uint32
}

const (
	ofnPathMustExist = 0x00000800
	ofnFileMustExist = 0x00001000
	ofnNoChangeDir   = 0x00000008
)

func openFileDialog(title, filter string) (string, bool) {
	if err := procGetOpenFileName.Find(); err != nil {
		return "", false
	}

	buf := make([]uint16, 4096)
	titlePtr, _ := syscall.UTF16PtrFromString(title)

	// Conservar los \x00 internos en lpstrFilter (terminado en doble \x00).
	filterRunes := utf16.Encode([]rune(filter))
	if len(filterRunes) == 0 || filterRunes[len(filterRunes)-1] != 0 {
		filterRunes = append(filterRunes, 0)
	}

	var ofn openFileNameW
	ofn.lStructSize = uint32(unsafe.Sizeof(ofn))
	ofn.lpstrFilter = &filterRunes[0]
	ofn.nFilterIndex = 1
	ofn.lpstrFile = &buf[0]
	ofn.nMaxFile = uint32(len(buf))
	ofn.lpstrTitle = titlePtr
	ofn.Flags = ofnPathMustExist | ofnFileMustExist | ofnNoChangeDir

	ret, _, _ := procGetOpenFileName.Call(uintptr(unsafe.Pointer(&ofn)))
	if ret == 0 {
		return "", false
	}
	selected := strings.TrimSpace(syscall.UTF16ToString(buf))
	if selected == "" {
		return "", false
	}
	return filepath.Clean(selected), true
}

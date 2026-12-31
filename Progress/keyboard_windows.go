//go:build windows

package progress

import (
	"context"
	"syscall"
	"time"
	"unsafe"
)

const (
	stdInputHandle     = ^uintptr(10) + 1 // -10 (STD_INPUT_HANDLE)
	winKeyEvent        = 0x0001
	winCtrlKeyMask     = 0x0008 | 0x0004 // LEFT_CTRL_PRESSED | RIGHT_CTRL_PRESSED
)

type winKeyEventRecord struct {
	KeyDown         int32
	RepeatCount     uint16
	VirtualKeyCode  uint16
	VirtualScanCode uint16
	UnicodeChar     uint16
	ControlKeyState uint32
}

type winInputRecord struct {
	EventType uint16
	_         uint16
	KeyEvent  winKeyEventRecord
}

// StartKeyboardListener inicia la escucha no-bloqueante en Windows usando la API
// nativa de consola (kernel32.dll), compatible con cmd.exe, PowerShell y Windows Terminal.
func (p *Pipeline) StartKeyboardListener(ctx context.Context, callbacks ...KeyboardActionCallback) {
	var cb KeyboardActionCallback
	if len(callbacks) > 0 && callbacks[0] != nil {
		cb = callbacks[0]
	}

	go func() {
		kernel32 := syscall.NewLazyDLL("kernel32.dll")
		procGetStdHandle := kernel32.NewProc("GetStdHandle")
		procFlushConsole := kernel32.NewProc("FlushConsoleInputBuffer")
		procGetNumEvents := kernel32.NewProc("GetNumberOfConsoleInputEvents")
		procReadInput := kernel32.NewProc("ReadConsoleInputW")

		hStdin, _, _ := procGetStdHandle.Call(stdInputHandle)
		var dummy uint32
		if r, _, _ := procGetNumEvents.Call(hStdin, uintptr(unsafe.Pointer(&dummy))); r != 0 {
			_, _, _ = procFlushConsole.Call(hStdin)
			ticker := time.NewTicker(40 * time.Millisecond)
			defer ticker.Stop()

			var rec winInputRecord
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					for {
						var avail uint32
						ok, _, _ := procGetNumEvents.Call(hStdin, uintptr(unsafe.Pointer(&avail)))
						if ok == 0 || avail == 0 {
							break
						}
						var read uint32
						ok, _, _ = procReadInput.Call(hStdin, uintptr(unsafe.Pointer(&rec)), 1, uintptr(unsafe.Pointer(&read)))
						if ok == 0 || read == 0 {
							break
						}
						if rec.EventType != winKeyEvent || rec.KeyEvent.KeyDown == 0 {
							continue
						}
						// Ignorar combinaciones con Ctrl (ej. Ctrl+C)
						if rec.KeyEvent.ControlKeyState&winCtrlKeyMask != 0 {
							continue
						}
						r := rec.KeyEvent.UnicodeChar
						if r == 0 || r > 127 {
							continue
						}
						p.dispatchKeyboardByte(byte(r), cb)
					}
				}
			}
		}

		// Fallback legacy si stdin no es un console handle estándar
		msvcrt := syscall.NewLazyDLL("msvcrt.dll")
		procKbhit := msvcrt.NewProc("_kbhit")
		procGetch := msvcrt.NewProc("_getch")
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r, _, _ := procKbhit.Call()
				if r == 0 {
					continue
				}
				chCall, _, _ := procGetch.Call()
				if chCall == 0 || chCall == 0xE0 {
					_, _, _ = procGetch.Call()
					continue
				}
				p.dispatchKeyboardByte(byte(chCall), cb)
			}
		}
	}()
}

func (p *Pipeline) dispatchKeyboardByte(ch byte, cb KeyboardActionCallback) {
	switch ch {
	case 'p', 'P':
		p.Pause()
		if cb != nil {
			cb("PAUSE", p.CurrentWorkers())
		}
	case 'c', 'C':
		p.Resume()
		if cb != nil {
			cb("RESUME", p.CurrentWorkers())
		}
	case 's', 'S', 'g', 'G':
		if _, err := p.SavePending("", ""); err == nil && cb != nil {
			cb("SAVE", p.CurrentWorkers())
		}
	case '+', '=':
		newW := p.AddWorkers(1)
		if cb != nil {
			cb("SCALE_UP", newW)
		}
	case '-', '_':
		newW := p.RemoveWorkers(1)
		if cb != nil {
			cb("SCALE_DOWN", newW)
		}
	}
}

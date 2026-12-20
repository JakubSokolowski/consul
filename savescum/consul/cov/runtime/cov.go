package runtime

import (
	"encoding/binary"
	"os"
	"strconv"
	"syscall"
	"unicode/utf8"
)

const (
	totalBytes    = 256 * 1024
	headerBytes   = 4096
	defaultOffset = 4096
	defaultSize   = 65536
	abiVersion    = 1
	maxSlots      = 15
	slotFlagAct   = 1
)

var (
	fallbackSlot [defaultSize]byte
	slot         []byte = fallbackSlot[:]
	slotMask     uint32 = defaultSize - 1
	mapped       bool
)

func init() {
	initCoverage()
}

func Fnv1a32(s string) uint32 {
	var h uint32 = 0x811c9dc5
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 0x01000193
	}
	return h
}

func validSlot(offset, size uint32) bool {
	if offset < headerBytes || offset%headerBytes != 0 {
		return false
	}
	if size < headerBytes || size > defaultSize || (size&(size-1)) != 0 {
		return false
	}
	return offset <= totalBytes && size <= totalBytes-offset
}

func parseEnvU32(key string) (uint32, bool) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(v), true
}

func initStandaloneHeader(base []byte, service string) {
	for i := 0; i < headerBytes; i++ {
		base[i] = 0
	}
	copy(base[0:8], "SVSCOV01")
	binary.LittleEndian.PutUint32(base[8:12], abiVersion)
	binary.LittleEndian.PutUint32(base[12:16], totalBytes)
	binary.LittleEndian.PutUint32(base[16:20], 1)

	desc := base[64:128]
	binary.LittleEndian.PutUint16(desc[0:2], 0)
	binary.LittleEndian.PutUint16(desc[2:4], slotFlagAct)
	binary.LittleEndian.PutUint32(desc[4:8], Fnv1a32(service))
	binary.LittleEndian.PutUint32(desc[8:12], defaultOffset)
	binary.LittleEndian.PutUint32(desc[12:16], defaultSize)
	end := len(service)
	if end > 32 {
		end = 32
		for end > 0 && !utf8.RuneStart(service[end]) {
			end--
		}
	}
	copy(desc[16:48], service[:end])
}

func initCoverage() {
	path := os.Getenv("SAVESCUM_COV_PATH")
	if path == "" {
		path = "/dev/savescum-cov"
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return
	}
	defer f.Close()

	envOff, hasOff := parseEnvU32("SAVESCUM_COV_OFFSET")
	envSize, hasSize := parseEnvU32("SAVESCUM_COV_SIZE")
	if hasOff && hasSize && validSlot(envOff, envSize) {
		buf, err := syscall.Mmap(
			int(f.Fd()),
			int64(envOff),
			int(envSize),
			syscall.PROT_READ|syscall.PROT_WRITE,
			syscall.MAP_SHARED,
		)
		if err != nil {
			return
		}
		slot = buf
		slotMask = envSize - 1
		mapped = true
		return
	}

	buf, err := syscall.Mmap(
		int(f.Fd()),
		0,
		totalBytes,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_SHARED,
	)
	if err != nil {
		return
	}

	off := uint32(defaultOffset)
	sz := uint32(defaultSize)

	allZero := true
	for i := 0; i < 8; i++ {
		if buf[i] != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		svc := os.Getenv("SAVESCUM_COV_SERVICE")
		if svc == "" {
			svc = "default"
		}
		initStandaloneHeader(buf, svc)
	} else if string(buf[0:8]) == "SVSCOV01" {
		count := binary.LittleEndian.Uint32(buf[16:20])
		wanted, _ := parseEnvU32("SAVESCUM_COV_SLOT")
		if count > 0 && count <= maxSlots {
			if wanted >= count {
				wanted = 0
			}
			descStart := 64 + int(wanted)*64
			dOff := binary.LittleEndian.Uint32(buf[descStart+8 : descStart+12])
			dLen := binary.LittleEndian.Uint32(buf[descStart+12 : descStart+16])
			if validSlot(dOff, dLen) {
				off = dOff
				sz = dLen
			}
		}
	} else {
		_ = syscall.Munmap(buf)
		return
	}

	slot = buf[off : off+sz]
	slotMask = sz - 1
	mapped = true
}

func IsMapped() bool {
	return mapped
}

func Hit(edge uint32) {
	idx := edge & slotMask
	c := slot[idx]
	if c < 255 {
		slot[idx] = c + 1
	}
}

func ClearSlot() {
	if !mapped {
		return
	}
	for i := range slot {
		slot[i] = 0
	}
}

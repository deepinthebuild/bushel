package p2p

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

type routingProcessStats struct {
	readBytes, writeBytes  uint64
	resident, peakResident uint64
}

func readRoutingProcessStats() (routingProcessStats, bool) {
	type ioCounters struct{ reads, writes, others, readBytes, writeBytes, otherBytes uint64 }
	type memoryCounters struct {
		size, pageFaults                                       uint32
		peakWorkingSet, workingSet, peakPagedPool, pagedPool   uintptr
		peakNonPagedPool, nonPagedPool, pagefile, peakPagefile uintptr
	}
	var io ioCounters
	mem := memoryCounters{size: uint32(unsafe.Sizeof(memoryCounters{}))}
	ioProc := windows.NewLazySystemDLL("kernel32.dll").NewProc("GetProcessIoCounters")
	memProc := windows.NewLazySystemDLL("psapi.dll").NewProc("GetProcessMemoryInfo")
	handle := uintptr(windows.CurrentProcess())
	ok, _, _ := ioProc.Call(handle, uintptr(unsafe.Pointer(&io)))
	if ok == 0 {
		return routingProcessStats{}, false
	}
	ok, _, _ = memProc.Call(handle, uintptr(unsafe.Pointer(&mem)), uintptr(mem.size))
	if ok == 0 {
		return routingProcessStats{}, false
	}
	return routingProcessStats{io.readBytes, io.writeBytes, uint64(mem.workingSet), uint64(mem.peakWorkingSet)}, true
}

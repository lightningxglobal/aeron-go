// Copyright 2016 Stanislav Liberman
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package memmap

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"unsafe"

	mapper "github.com/edsrzf/mmap-go"
	"github.com/lirm/aeron-go/aeron/logging"
)

// File owns one memory mapping and must not be copied after first use.
// Callers must stop all users of the mapped memory before closing it.
type File struct {
	closeMu sync.Mutex
	mmap    unsafe.Pointer
	size    int
}

var logger = logging.MustGetLogger("memmap")

// Each exact File owner retains its mapping until a successful Unmap.
// Virtual addresses can be reused after release; they are not ownership keys.
var memories = sync.Map{}

// GetFileSize is a helper function to retrieve file size
func GetFileSize(filename string) int64 {
	fi, err := os.Stat(filename)
	if err != nil {
		logger.Error(err)
		return -1
	}

	return fi.Size()
}

// MapExisting is the factory method used to create memory maps for existing file. This function will fail if
// the file does not exist.
func MapExisting(filename string, offset int64, length int) (*File, error) {
	logger.Debugf("Will try to map existing %s, %d, %d", filename, offset, length)

	/* #nosec G304 -- Read counters/logbuffers */
	f, err := os.OpenFile(filename, syscall.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}

	size := fi.Size()
	if size == 0 {
		return nil, errors.New("zero size for existing file")
	}
	if size < 0 {
		return nil, fmt.Errorf("mmap: stat %q returned %d", filename, size)
	}
	if size != int64(size) {
		return nil, fmt.Errorf("mmap: file %q is too large", filename)
	}

	var mapSize int
	if length != 0 {
		mapSize = length
	} else {
		mapSize = int(size)
	}

	logger.Debugf("Mapping existing file: fd: %d, size: %d, offset: %d", f.Fd(), size, offset)
	mmap, err := doMap(f, offset, mapSize)
	if err != nil {
		return nil, err
	}
	logger.Debugf("Mapped existing file @%v for %d", mmap.mmap, mmap.size)

	return mmap, err
}

// NewFile is a factory method to create a new memory mapped file with the specified capacity
func NewFile(filename string, offset int64, length int) (*File, error) {
	logger.Debugf("Will try to map new %s, %d, %d", filename, offset, length)

	/* #nosec G304 -- Read cluster-mark-service-0.dat */
	f, err := os.Create(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	_, err = f.Seek(int64(length-1), 0)
	if err == nil {
		_, err = f.Write([]byte("\000"))
	}
	if err != nil {
		return nil, removeHalfCreated(f, filename, fmt.Errorf("memmap: extend %s to %d bytes: %w", filename, length, err))
	}

	mmap, err := doMap(f, offset, length)
	if err != nil {
		return nil, err
	}
	logger.Debugf("Mapped a new file @%v for %d", mmap.mmap, mmap.size)

	return mmap, err
}

// removeHalfCreated deletes the file NewFile could not extend, so a later start
// does not mistake it for a valid mapping. Only a regular file is removed;
// device files and other non-regular targets are left alone.
func removeHalfCreated(f *os.File, filename string, err error) error {
	info, statErr := f.Stat()
	if statErr != nil {
		return errors.Join(err, statErr)
	}
	if info.Mode().IsRegular() {
		if removeErr := os.Remove(filename); removeErr != nil {
			return errors.Join(err, removeErr)
		}
	}
	return err
}

// GetMemoryPtr return the pointer to the mapped region of the file
func (mmap *File) GetMemoryPtr() unsafe.Pointer {
	return mmap.mmap
}

// GetMemorySize return the size of the mapped region of the file
func (mmap *File) GetMemorySize() int {
	return mmap.size
}

// Close serializes unmapping of this File. Successful Close is idempotent;
// a failed unmap retains the mapping for an explicit retry.
func (mmap *File) Close() (err error) {
	mmap.closeMu.Lock()
	defer mmap.closeMu.Unlock()
	mm, ok := memories.Load(mmap)
	if !ok {
		return nil
	}
	tomap := mm.(mapper.MMap)
	if err := tomap.Unmap(); err != nil {
		return err
	}
	memories.Delete(mmap)
	return nil
}

func doMap(f *os.File, offset int64, length int) (*File, error) {

	mm, err := mapper.MapRegion(f, length, mapper.RDWR, 0, offset)
	if err != nil {
		return nil, err
	}

	mmap := new(File)
	mmap.mmap = unsafe.Pointer(&mm[0])
	mmap.size = length

	memories.Store(mmap, mm)

	return mmap, err
}

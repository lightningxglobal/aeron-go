/*
Copyright 2016 Stanislav Liberman

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package atomic

import (
	"errors"
	"testing"
	"unsafe"
)

func TestValidateRegionRejectsNegativeAndOverflowingRegions(t *testing.T) {
	tests := []struct {
		name     string
		index    int32
		length   int32
		capacity int32
		wantErr  error
	}{
		{name: "negative index", index: -1, length: 0, capacity: 16, wantErr: ErrInvalidRegion},
		{name: "negative length", index: 0, length: -1, capacity: 16, wantErr: ErrInvalidRegion},
		{name: "index beyond capacity", index: 17, length: 0, capacity: 16, wantErr: ErrInvalidRegion},
		{name: "length beyond remaining capacity", index: 8, length: 9, capacity: 16, wantErr: ErrInvalidRegion},
		{name: "addition would overflow", index: 1, length: 1<<31 - 1, capacity: 16, wantErr: ErrInvalidRegion},
		{name: "empty terminal region", index: 16, length: 0, capacity: 16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateRegion(tt.index, tt.length, tt.capacity)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateRegion(%d, %d, %d) error = %v, want %v", tt.index, tt.length, tt.capacity, err, tt.wantErr)
			}
		})
	}
}

func TestValidateAlignmentUsesBackingAddressAndOffset(t *testing.T) {
	backing := make([]byte, 32)
	aligned := MakeBuffer(backing)
	if err := aligned.ValidateAlignment(0, 4); err != nil {
		t.Fatalf("4-byte aligned base rejected: %v", err)
	}
	if err := aligned.ValidateAlignment(8, 8); err != nil {
		t.Fatalf("8-byte aligned offset rejected: %v", err)
	}
	if err := aligned.ValidateAlignment(1, 4); !errors.Is(err, ErrUnaligned) {
		t.Fatalf("misaligned offset error = %v, want %v", err, ErrUnaligned)
	}

	misaligned := MakeBuffer(unsafe.Pointer(uintptr(unsafe.Pointer(&backing[0]))+1), int32(len(backing)-1))
	if err := misaligned.ValidateAlignment(0, 8); !errors.Is(err, ErrUnaligned) {
		t.Fatalf("misaligned backing error = %v, want %v", err, ErrUnaligned)
	}

	for _, alignment := range []int32{0, -1, 3} {
		if err := aligned.ValidateAlignment(0, alignment); !errors.Is(err, ErrInvalidAlignment) {
			t.Fatalf("alignment %d error = %v, want %v", alignment, err, ErrInvalidAlignment)
		}
	}
}

func TestMakeBufferDoesNotAcceptUintptr(t *testing.T) {
	backing := make([]byte, 8)
	fromUintptr := MakeBuffer(uintptr(unsafe.Pointer(&backing[0])), int32(len(backing)))
	if fromUintptr.Ptr() != nil {
		t.Fatalf("MakeBuffer accepted uintptr backing pointer %p", fromUintptr.Ptr())
	}

	for _, empty := range [][]byte{nil, {}} {
		buf := MakeBuffer(empty)
		if buf.Ptr() != nil || buf.Capacity() != 0 {
			t.Fatalf("empty slice produced ptr=%p capacity=%d", buf.Ptr(), buf.Capacity())
		}
	}
}

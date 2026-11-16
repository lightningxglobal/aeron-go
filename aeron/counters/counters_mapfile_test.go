package counters

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/lirm/aeron-go/aeron/util/memmap"
)

// This pins only the returned values. That the mapping is released is measured in
// cluster/client's TestRealDriverFailedConstructionReleasesResources (tag aeron).
func TestMapFileRejectsUnknownCncVersion(t *testing.T) {
	name := filepath.Join(t.TempDir(), CncFile)
	mapped, err := memmap.NewFile(name, 0, 64*1024)
	if err != nil {
		t.Fatalf("create CnC: %v", err)
	}
	if err = mapped.Close(); err != nil { // all zero: CnC version 0
		t.Fatalf("close CnC setup map: %v", err)
	}

	meta, cnc, err := MapFile(name)
	if meta != nil || cnc != nil || err == nil || !strings.Contains(err.Error(), "version not understood: version=0") {
		t.Fatalf("MapFile = (%v, %v, %v), want (nil, nil, version error)", meta, cnc, err)
	}
	if _, joined := err.(interface{ Unwrap() []error }); joined {
		t.Fatalf("MapFile error %v is joined although releasing the mapping succeeded", err)
	}
}

package lifetime

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestLifetime(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Lifetime Foundation Suite")
}

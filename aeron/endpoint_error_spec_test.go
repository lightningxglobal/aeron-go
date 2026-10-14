package aeron

import (
	"sync"
	"testing"

	ginkgo "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func endpointErrorTestConductor(handler func(error)) *ClientConductor {
	cc := &ClientConductor{errorHandler: handler}
	cc.releaseCond = sync.NewCond(&cc.adminLock)
	return cc
}

func TestEndpointErrorCompatibility(t *testing.T) {
	RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Endpoint Error Compatibility Suite")
}

var _ = ginkgo.Describe("literal endpoint error delivery", func() {
	ginkgo.DescribeTable("preserves driver message text for a matching resource",
		func(publication bool, message string) {
			var received []string
			cc := endpointErrorTestConductor(func(err error) { received = append(received, err.Error()) })
			if publication {
				cc.pubs = []*publicationStateDefn{
					{publication: &Publication{channelStatusIndicatorID: 7}},
					{publication: &Publication{channelStatusIndicatorID: 8}},
					{}, // Registration has no published resource yet.
				}
			} else {
				cc.subs = []*subscriptionStateDefn{
					{subscription: &Subscription{channelStatusID: 7}},
					{subscription: &Subscription{channelStatusID: 8}},
					{},
				}
			}

			cc.OnChannelEndpointError(7, message)

			Expect(received).To(Equal([]string{message}))
		},
		ginkgo.Entry("publication with a literal percent", true, "endpoint at 100%"),
		ginkgo.Entry("publication with a literal format verb", true, "endpoint %s unavailable"),
		ginkgo.Entry("subscription with a literal percent", false, "endpoint at 100%"),
		ginkgo.Entry("subscription with a literal format verb", false, "endpoint %s unavailable"),
	)

	ginkgo.It("does not notify unrelated or unpublished publication and subscription resources", func() {
		var received []string
		cc := endpointErrorTestConductor(func(err error) { received = append(received, err.Error()) })
		cc.pubs = []*publicationStateDefn{
			{publication: &Publication{channelStatusIndicatorID: 8}},
			{},
		}
		cc.subs = []*subscriptionStateDefn{
			{subscription: &Subscription{channelStatusID: 8}},
			{},
		}

		cc.OnChannelEndpointError(7, "endpoint %s at 100%")

		Expect(received).To(BeEmpty())
	})
})

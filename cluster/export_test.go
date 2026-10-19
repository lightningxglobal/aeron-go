package cluster

// requestStopForTest is the termination specs' stop seam.
func requestStopForTest(agent *ClusteredServiceAgent) { agent.RequestStop() }

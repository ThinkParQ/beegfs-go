package workermgr

import (
	"fmt"
	"sync"
	"time"

	"github.com/thinkparq/beegfs-go/common/types"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"github.com/thinkparq/protobuf/go/flex"
)

// A Pool defines a pool of workers and methods for automatically assigning work
// requests to the least busy node in the pool and updating outstanding work
// requests.
//
// NewManager fills in every field except the scheduler state, before any goroutine uses the pool.
// After that the node set and configuration never change, so they are read without a lock. Only
// the scheduler state changes while the pool is in use, and mu guards it.
type Pool struct {
	// What type of workers are in this pool. Pools are generally organized into
	// a map based on their NodeType.
	nodeType worker.Type
	// All nodes in a particular pool should be the same underlying type,
	// otherwise when assigning work requests, nodes will reject any requests
	// they do not support.
	nodes []worker.Worker
	// Node map should contain the same entries as nodes.
	// We use a map for quick lookup of a particular node.
	nodeMap map[string]worker.Worker
	// Next is the index of the next worker that should be assigned a request. It is the only
	// scheduler state today.
	next int
	// mu guards the scheduler state. Concurrent job submissions each pick a node, so each one
	// reads and advances that state. Never hold mu across a call to a node. A node can take a long
	// time to answer, and every assignment to the pool would wait for it.
	mu *sync.Mutex
	// All worker nodes in a particular pool share the same configuration.
	workerConfig *flex.UpdateConfigRequest
}

func (p *Pool) HandleAll(wg *sync.WaitGroup, requiredFeatures map[string]*flex.Feature) {

	// TODO: https://github.com/ThinkParQ/bee-remote/issues/12
	// When initially connecting to a node we need to tell it what to do
	// with any outstanding work requests. For example if any were cancelled
	// while it was offline. For now we don't allow modifying WRs on offline
	// nodes so just tell it to resume all requests.
	wrUpdates := flex.BulkUpdateWorkRequest_builder{
		NewState: flex.BulkUpdateWorkRequest_UNCHANGED,
	}.Build()

	for _, node := range p.nodes {
		go node.Handle(wg, p.workerConfig, wrUpdates, requiredFeatures)
	}
}

func (p *Pool) StopAll() {
	for _, node := range p.nodes {
		go node.Stop()
	}
}

const (
	assignStartupRetries = 3
	assignRetryInterval  = 1 * time.Second
)

// assignToLeastBusyWorker assigns the work request to the least busy node in the pool. It returns
// the ID of the assigned node and the response from the node, or an error if the request could not
// be assigned to a node. Note errors always mean the request was not assigned to a node, and the
// caller is not expected to try and cancel or otherwise cleanup the request.
//
// originNodeID names the node that submitted the job this request belongs to, or is empty when the
// job came from somewhere that is not a worker node (such as the CLI). It only breaks ties among
// draining nodes, see assignmentCandidates.
func (p *Pool) assignToLeastBusyWorker(wr *flex.WorkRequest, originNodeID string) (string, *flex.Work, error) {

	var multiErr types.MultiError

	for i := 0; ; i++ {
		candidates, alternates, poolSize, stillStarting := p.assignmentCandidates(originNodeID)
		if poolSize == 0 {
			return "", nil, fmt.Errorf("unable to assign work request to the %s node pool: %w", p.nodeType, ErrNoWorkersInPool)
		}

		// Draining nodes are offered the request only after every online node declines. They accept it
		// so it survives in their work journal and runs when they restart, which is better than
		// failing the job outright, but they cannot run it now so they are always the last choice.
		attempts := make([]worker.Worker, 0, len(candidates)+len(alternates))
		attempts = append(attempts, candidates...)
		attempts = append(attempts, alternates...)

		for _, node := range attempts {
			work, err := node.SubmitWork(wr)
			if err == nil {
				return node.GetID(), work, nil
			}
			multiErr.Errors = append(multiErr.Errors, fmt.Errorf("node: %s - error: %w", node.GetID(), err))
		}

		if !stillStarting || i >= assignStartupRetries {
			break
		}
		time.Sleep(assignRetryInterval)
	}

	if len(multiErr.Errors) > 0 {
		return "", nil, fmt.Errorf("unable to assign to the %s pool: %w (%s)", p.nodeType, ErrFromAllWorkers, &multiErr)
	}

	return "", nil, fmt.Errorf("unable to assign to the %s pool: %w", p.nodeType, ErrNoWorkersConnected)
}

// AvailableWorkers returns how many work requests the pool can run concurrently, summed over the
// nodes that are currently eligible for assignment. Nodes that have not reported a worker count
// (they predate num_workers in the heartbeat response, or have not been heard from yet) contribute
// worker.AssumedNumWorkers so a mixed or still starting pool is not undercounted. Zero means no
// node is currently eligible, in which case the caller should size work on its own terms rather
// than treating the cluster as having no capacity.
//
// It reads no scheduler state, so it does not take mu. Each node guards its own state and worker
// count.
func (p *Pool) AvailableWorkers() int {
	available := 0
	for _, node := range p.nodes {
		// DRAINING nodes may still be handed a request as a last resort, but they cannot run one
		// before they restart, so they are no capacity for a job being sized now.
		if node.GetState() != worker.ONLINE {
			continue
		}
		if numWorkers := node.GetNumWorkers(); numWorkers > 0 {
			available += numWorkers
		} else {
			available += worker.AssumedNumWorkers
		}
	}
	return available
}

// assignmentCandidates returns the nodes that may be offered a work request, in the order they
// should be tried, along with the total pool size and whether any node has yet to connect for the
// first time. It advances the round robin cursor so concurrent submissions start from different
// nodes.
//
// Nodes are returned in two tiers. candidates are online and can run the request now. draining nodes
// cannot, and are only worth offering a request once every candidate has declined; a draining node
// matching originNodeID is put first among them because a node is guaranteed to still be able to
// journal a request it submitted itself, which is not true of another node that may be further
// through its own shutdown. Online nodes are deliberately left in round robin order so an
// originating node is not favored while the pool is healthy.
func (p *Pool) assignmentCandidates(originNodeID string) (candidates []worker.Worker, draining []worker.Worker, poolSize int, stillStarting bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	poolSize = len(p.nodes)
	if poolSize == 0 {
		return nil, nil, 0, false
	}

	// TODO: Implement a more advanced mechanism to get the least busy worker in the pool. For now
	// we'll just assign work requests round robin so just advance the next cursor wrapping around if
	// needed. However this will usually lead to imbalanced utilization as work requests are expected
	// to take varying times to complete.
	//
	// Ideally move to a weighted system that takes into consideration the size of the work request.
	start := p.next
	p.next = (p.next + 1) % poolSize

	for i := range poolSize {
		node := p.nodes[(start+i)%poolSize]
		switch node.GetState() {
		case worker.ONLINE:
			candidates = append(candidates, node)
		case worker.DRAINING:
			if originNodeID != "" && node.GetID() == originNodeID {
				draining = append([]worker.Worker{node}, draining...)
			} else {
				draining = append(draining, node)
			}
		case worker.UNKNOWN:
			// Technically, workers that are offline could also come back online but don't retry for
			// them since their connection handler's retry is based on an exponential backoff delay
			// which is mostly likely MaxReconnectBackoff (user configurable) and likely on the
			// order of minutes.
			stillStarting = true
		}
	}

	return candidates, draining, poolSize, stillStarting
}

// updateWorkRequest on node takes a jobID and a work result representing a
// single outstanding work request for the job and attempts set a new state on
// the remote worker node. It returns the work response from the remote node or
// an error if the node was unable to apply the new state or a network/local error
// occurred preventing the remote node form being updated.
//
// It reads no scheduler state, so it does not take mu. The call to the node can block for as long
// as the node takes to answer. A sync node answering a cancel waits for its worker to finish, and
// the worker may itself be waiting to report to Remote.
//
// TODO: When a weighted scheduler replaces round robin, it should account for cancelled work
// requests. Update its state under mu after the call to the node returns, never across the call.
func (p *Pool) updateWorkRequestOnNode(jobID string, workResult worker.WorkResult, newState flex.UpdateWorkRequest_NewState) (*flex.Work, error) {
	node, ok := p.nodeMap[workResult.AssignedNode]
	if !ok {
		return nil, ErrWorkerNotInPool
	}

	updateRequest := flex.UpdateWorkRequest_builder{
		JobId:     jobID,
		RequestId: workResult.WorkResult.GetRequestId(),
		NewState:  newState,
	}.Build()

	return node.UpdateWork(updateRequest)
}

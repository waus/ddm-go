package syncengine

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/waus/ddm-go/pkg/proto"
)

type syncCheckpoint struct {
	local, remote       proto.MessageIndexNodeID
	hasLocal, hasRemote bool
	pull, push          []proto.StreamPrefix
}

func (c syncCheckpoint) matches(other syncCheckpoint) bool {
	return c.local == other.local && c.remote == other.remote &&
		c.hasLocal == other.hasLocal && c.hasRemote == other.hasRemote &&
		slices.Equal(c.pull, other.pull) && slices.Equal(c.push, other.push)
}

func nodeKey(node *proto.MessageIndexNode) string {
	if node.Leaf != nil {
		return node.Leaf.SyncBlobID.Hex()
	}
	return node.Branch.Prefix
}

func overlapsCoverage(key string, coverage []proto.StreamPrefix) bool {
	for _, prefix := range coverage {
		if strings.HasPrefix(key, string(prefix)) || strings.HasPrefix(string(prefix), key) {
			return true
		}
	}
	return false
}

// reconcile compares captured subtrees in both directions, aligning compressed paths.
func reconcile(ctx context.Context, validate BlobValidator, localNode, remoteNode *proto.MessageIndexNode,
	local, remote *source, pull, push []proto.StreamPrefix) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, node := range []*proto.MessageIndexNode{localNode, remoteNode} {
		if node != nil {
			if err := node.Validate(); err != nil {
				return sourceCheckInvalid("validate index node: %v", err)
			}
		}
	}
	if localNode == nil && remoteNode == nil {
		return nil
	}
	if localNode != nil && remoteNode != nil && localNode.Hash() == remoteNode.Hash() {
		syncSourceNodesMetric.WithLabelValues(remote.ID(), syncNodeType(remoteNode), "cached").Inc()
		return nil
	}
	if localNode == nil {
		if !overlapsCoverage(nodeKey(remoteNode), pull) {
			return nil
		}
		existing, err := local.GetMessageIndexNode(ctx, remoteNode.Hash())
		if err != nil {
			return err
		}
		if existing != nil {
			return nil
		}
		if remoteNode.Leaf != nil {
			return importLeaf(ctx, validate, *remoteNode.Leaf, remote, local)
		}
	}
	if remoteNode == nil {
		if !overlapsCoverage(nodeKey(localNode), push) {
			return nil
		}
		existing, err := remote.GetMessageIndexNode(ctx, localNode.Hash())
		if err != nil {
			return err
		}
		if existing != nil {
			return nil
		}
		if localNode.Leaf != nil {
			return importLeaf(ctx, validate, *localNode.Leaf, local, remote)
		}
	}
	key := ""
	if localNode != nil {
		key = nodeKey(localNode)
	} else {
		key = nodeKey(remoteNode)
	}
	depth := len(key)
	if remoteNode != nil && localNode != nil {
		other := nodeKey(remoteNode)
		depth = 0
		for depth < len(key) && depth < len(other) && key[depth] == other[depth] {
			depth++
		}
	}
	prefix := key[:depth]
	if !overlapsCoverage(prefix, pull) && !overlapsCoverage(prefix, push) {
		return nil
	}
	left, err := reconcileChildren(ctx, local, localNode, depth)
	if err != nil {
		return err
	}
	right, err := reconcileChildren(ctx, remote, remoteNode, depth)
	if err != nil {
		return err
	}
	// Vary traversal order to spread concurrent exchanges across subtrees.
	for _, slot := range rand.Perm(len(left)) {
		if err := reconcile(ctx, validate, left[slot], right[slot], local, remote, pull, push); err != nil {
			return err
		}
	}
	return nil
}

// A compressed path stays intact until its branch depth is reached.
func reconcileChildren(ctx context.Context, source *source, node *proto.MessageIndexNode, depth int) ([]*proto.MessageIndexNode, error) {
	children := make([]*proto.MessageIndexNode, len(proto.MessageIndexBranch{}.ChildrenIDs))
	if node == nil {
		return children, nil
	}
	if node.Branch != nil && len(node.Branch.Prefix) == depth {
		loaded, err := checkSourceLoadChildren(ctx, source, *node.Branch)
		if err != nil {
			return children, err
		}
		copy(children[:], loaded[:])
		return children, nil
	}
	children[strings.IndexByte("0123456789abcdef", nodeKey(node)[depth])] = node
	return children, nil
}

func syncPrefixMatchesLeaf(syncPrefix string, id proto.SyncBlobID) bool {
	if syncPrefix == "" {
		return true
	}
	return strings.HasPrefix(id.Hex(), syncPrefix)
}

func syncNodeType(node *proto.MessageIndexNode) string {
	if node == nil {
		return "unknown"
	}
	if node.Leaf != nil {
		return "leaf"
	}
	return "branch"
}

// syncSubtree resolves a prefix within the captured snapshot.
func syncSubtree(ctx context.Context, from *source, node *proto.MessageIndexNode, prefix string) (*proto.MessageIndexNode, error) {
	for node != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := node.Validate(); err != nil {
			return nil, sourceCheckInvalid("validate index node: %v", err)
		}
		if node.Leaf != nil {
			if syncPrefixMatchesLeaf(prefix, node.Leaf.SyncBlobID) {
				return node, nil
			}
			return nil, nil
		}
		branch := node.Branch
		if strings.HasPrefix(branch.Prefix, prefix) {
			return node, nil
		}
		if !strings.HasPrefix(prefix, branch.Prefix) {
			return nil, nil
		}
		children, err := checkSourceLoadChildren(ctx, from, *branch)
		if err != nil {
			return nil, err
		}
		node = children[strings.IndexByte("0123456789abcdef", prefix[len(branch.Prefix)])]
	}
	return nil, nil
}

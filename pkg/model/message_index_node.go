package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/waus/ddm-go/pkg/proto"
)

type messageIndexNodeKind uint8

type messageIndexNode struct {
	kind          messageIndexNodeKind
	prefix        string
	hash          proto.MessageIndexNodeID
	leafTTL       uint32
	childrenCount uint32
	minChildTTL   uint32
	maxChildTTL   uint32
	children      [16]*messageIndexNode
}

func newEmptyMessageIndexNode() *messageIndexNode {
	node := &messageIndexNode{
		kind: messageIndexNodeKindBranch,
	}
	node.hash = node.calcHash()
	return node
}

func newMessageIndexNodeLeaf(prefix string, ttl uint32) *messageIndexNode {
	node := &messageIndexNode{
		kind:    messageIndexNodeKindLeaf,
		prefix:  prefix,
		leafTTL: ttl,
	}
	node.hash = node.calcHash()
	return node
}

func addMessageIndexNode(root *messageIndexNode, prefix string, ttl uint32) (*messageIndexNode, error) {
	if root == nil {
		root = newEmptyMessageIndexNode()
	}
	return root.add(prefix, ttl)
}

func collectExpiredMessageIndexGarbage(root *messageIndexNode, lessOrEqualTTL uint32) (*messageIndexNode, error) {
	if root == nil {
		return newEmptyMessageIndexNode(), nil
	}

	node, removed, err := root.collectExpiredGarbage(lessOrEqualTTL)
	if err != nil {
		return nil, err
	}
	if removed {
		return newEmptyMessageIndexNode(), nil
	}
	return node, nil
}

func (n *messageIndexNode) add(prefix string, ttl uint32) (*messageIndexNode, error) {
	if n == nil {
		return newEmptyMessageIndexNode().add(prefix, ttl)
	}
	if err := n.validate(); err != nil {
		return nil, fmt.Errorf("validate node value: %w", err)
	}

	sharedLen := sharedPrefixLen(n.prefix, prefix)
	var next *messageIndexNode
	if sharedLen == len(n.prefix) {
		if n.isLeaf() {
			return n, nil
		}

		index := nibbleIndex(prefix[sharedLen])
		nextChild := n.children[index]
		if nextChild == nil {
			nextChild = newMessageIndexNodeLeaf(prefix, ttl)
		} else {
			var err error
			nextChild, err = nextChild.add(prefix, ttl)
			if err != nil {
				return nil, err
			}
		}

		copied := *n
		copied.children[index] = nextChild
		copied.minChildTTL = minTTL(copied.minChildTTL, nextChild.MinChildTTL())
		copied.maxChildTTL = maxTTL(copied.maxChildTTL, nextChild.MaxChildTTL())
		next = &copied
	} else {
		newChild := newMessageIndexNodeLeaf(prefix, ttl)
		next = &messageIndexNode{
			kind:        messageIndexNodeKindBranch,
			prefix:      prefix[:sharedLen],
			minChildTTL: minTTL(n.MinChildTTL(), newChild.MaxChildTTL()),
			maxChildTTL: maxTTL(n.MaxChildTTL(), newChild.MaxChildTTL()),
		}
		a := nibbleIndex(prefix[sharedLen])
		b := nibbleIndex(n.prefix[sharedLen])
		next.children[a] = newChild
		next.children[b] = n
	}

	next.childrenCount = 0
	for _, child := range next.children {
		if child == nil {
			continue
		}
		next.childrenCount += child.ChildrenCount()
	}
	next.hash = next.calcHash()
	if err := next.validate(); err != nil {
		return nil, fmt.Errorf("validate node value: %w", err)
	}
	return next, nil
}

func (n *messageIndexNode) collectExpiredGarbage(lessOrEqualTTL uint32) (*messageIndexNode, bool, error) {
	if n == nil {
		return nil, true, nil
	}
	if n.isLeaf() {
		if n.leafTTL <= lessOrEqualTTL {
			return nil, true, nil
		}
		return n, false, nil
	}
	if n.minChildTTL > lessOrEqualTTL && n.minChildTTL != 0 {
		return n, false, nil
	}

	copied := *n
	copied.children = [16]*messageIndexNode{}
	copied.childrenCount = 0
	copied.minChildTTL = 0
	copied.maxChildTTL = 0

	directChildren := 0
	var onlyChild *messageIndexNode
	for index, child := range n.children {
		if child == nil {
			continue
		}

		nextChild, removed, err := child.collectExpiredGarbage(lessOrEqualTTL)
		if err != nil {
			return nil, false, fmt.Errorf("collect expired garbage: %w", err)
		}
		if removed {
			continue
		}

		copied.children[index] = nextChild
		directChildren++
		onlyChild = nextChild
		if copied.childrenCount == 0 {
			copied.minChildTTL = nextChild.MinChildTTL()
			copied.maxChildTTL = nextChild.MaxChildTTL()
		} else {
			copied.minChildTTL = minTTL(copied.minChildTTL, nextChild.MinChildTTL())
			copied.maxChildTTL = maxTTL(copied.maxChildTTL, nextChild.MaxChildTTL())
		}
		copied.childrenCount += nextChild.ChildrenCount()
	}

	if copied.childrenCount == 0 {
		return nil, true, nil
	}
	if directChildren == 1 && onlyChild != nil {
		return onlyChild, false, nil
	}

	copied.hash = copied.calcHash()
	if err := copied.validate(); err != nil {
		return nil, false, fmt.Errorf("validate node value: %w", err)
	}
	return &copied, false, nil
}

func (n *messageIndexNode) Prefix() string {
	if n == nil {
		return ""
	}
	return n.prefix
}

func (n *messageIndexNode) ChildrenCount() uint32 {
	if n == nil {
		return 0
	}
	if n.isLeaf() {
		return 1
	}
	return n.childrenCount
}

func (n *messageIndexNode) MinChildTTL() uint32 {
	if n == nil {
		return 0
	}
	if n.isLeaf() {
		return n.leafTTL
	}
	return n.minChildTTL
}

func (n *messageIndexNode) MaxChildTTL() uint32 {
	if n == nil {
		return 0
	}
	if n.isLeaf() {
		return n.leafTTL
	}
	return n.maxChildTTL
}

func (n *messageIndexNode) Hash() proto.MessageIndexNodeID {
	if n == nil {
		return proto.MessageIndexNodeID{}
	}
	return n.hash
}

func (n *messageIndexNode) SyncBlobID() (proto.SyncBlobID, bool, error) {
	if n == nil || !n.isLeaf() {
		return proto.SyncBlobID{}, false, nil
	}
	rawID, err := hex.DecodeString(n.prefix)
	if err != nil {
		return proto.SyncBlobID{}, false, fmt.Errorf("decode sync blob id: %w", err)
	}
	if len(rawID) != proto.SyncBlobIDSize {
		return proto.SyncBlobID{}, false, fmt.Errorf("invalid sync blob id length %d", len(rawID))
	}
	var blobID proto.SyncBlobID
	copy(blobID[:], rawID)
	return blobID, true, nil
}

func (n *messageIndexNode) Child(index uint8) (*messageIndexNode, bool) {
	if n == nil || n.isLeaf() {
		return nil, false
	}
	if index >= uint8(len(n.children)) || n.children[index] == nil {
		return nil, false
	}
	return n.children[index], true
}

func (n *messageIndexNode) String() string {
	return fmt.Sprintf(
		"messageIndexNode{prefix:%q children_count:%d min_child_ttl:%d max_child_ttl:%d is_leaf:%t hash:%s}",
		n.Prefix(),
		n.ChildrenCount(),
		n.MinChildTTL(),
		n.MaxChildTTL(),
		n.isLeaf(),
		hex.EncodeToString(n.hash[:]),
	)
}

func (n *messageIndexNode) Proto() (proto.MessageIndexNode, error) {
	if n == nil {
		n = newEmptyMessageIndexNode()
	}
	if err := n.validate(); err != nil {
		return proto.MessageIndexNode{}, err
	}
	if n.isLeaf() {
		blobID, _, err := n.SyncBlobID()
		if err != nil {
			return proto.MessageIndexNode{}, err
		}
		return proto.MessageIndexNode{
			Leaf: &proto.MessageIndexLeaf{
				SyncBlobID: blobID,
				TTL:        n.leafTTL,
			},
		}, nil
	}

	var childrenIDs [16]*proto.MessageIndexNodeID
	for i, child := range n.children {
		if child == nil {
			continue
		}
		childID := child.hash
		childrenIDs[i] = &childID
	}
	return proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			Prefix:        n.prefix,
			ChildrenCount: n.childrenCount,
			MinTTL:        n.minChildTTL,
			MaxTTL:        n.maxChildTTL,
			ChildrenIDs:   childrenIDs,
		},
	}, nil
}

func (n *messageIndexNode) calcHash() proto.MessageIndexNodeID {
	if n.isLeaf() {
		blobID, _, err := n.SyncBlobID()
		if err != nil {
			panic(fmt.Sprintf("decode message index leaf prefix: %v", err))
		}
		return sha256.Sum256(blobID[:])
	}

	digest := sha256.New()
	for _, child := range n.children {
		if child == nil {
			continue
		}
		if _, err := digest.Write(child.hash[:]); err != nil {
			panic(fmt.Sprintf("hash message index node: %v", err))
		}
	}
	var sum proto.MessageIndexNodeID
	copy(sum[:], digest.Sum(nil))
	return sum
}

func (n *messageIndexNode) isLeaf() bool {
	return n != nil && n.kind == messageIndexNodeKindLeaf
}

func (n *messageIndexNode) validate() error {
	if n == nil {
		return nil
	}

	switch n.kind {
	case messageIndexNodeKindBranch:
		if n.leafTTL != 0 {
			return fmt.Errorf("branch variant must not carry leaf payload")
		}
	case messageIndexNodeKindLeaf:
		if n.childrenCount != 0 || n.minChildTTL != 0 || n.maxChildTTL != 0 || n.children != [16]*messageIndexNode{} {
			return fmt.Errorf("leaf variant must not carry branch payload")
		}
	default:
		return fmt.Errorf("invalid node kind %d", n.kind)
	}
	return nil
}

func minTTL(a, b uint32) uint32 {
	if a == 0 {
		return b
	}
	if a < b {
		return a
	}
	return b
}

func maxTTL(a, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}

func sharedPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func nibbleIndex(b byte) int {
	switch {
	case b >= '0' && b <= '9':
		return int(b - '0')
	case b >= 'a' && b <= 'f':
		return int(b-'a') + 10
	default:
		panic(fmt.Sprintf("invalid nibble %q", b))
	}
}

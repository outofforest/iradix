package iradix

import (
	"bytes"
	"slices"
)

// New returns an empty Tree.
// Tree implements an immutable radix tree. This can be treated as a
// Dictionary abstract data type. The main advantage over a standard
// hash map is prefix-based lookups and ordered iteration. The immutability
// means that it is safe to concurrently read from a Tree without any
// coordination.
func New[T comparable]() *Node[T] {
	return &Node[T]{}
}

// NewTxn creates new transaction that can be used to mutate the tree.
func NewTxn[T comparable](root *Node[T]) *Txn[T] {
	return &Txn[T]{
		revision: root.revision + 1,
		root:     root,
	}
}

// Txn is a transaction on the tree. This transaction is applied
// atomically and returns a new tree when committed. A transaction
// is not thread safe, and should only be used by a single goroutine.
type Txn[T comparable] struct {
	t        T
	revision uint64

	// root is the modified root for the transaction.
	root *Node[T]
}

// Root returns the current root of the radix tree within this
// transaction. The root is not safe across insert and delete operations,
// but can be used to read the current state during a transaction.
func (t *Txn[T]) Root() *Node[T] {
	return t.root
}

// Get is used to lookup a specific key, returning
// the value and if it was found.
func (t *Txn[T]) Get(k []byte) T {
	return t.root.Get(k)
}

type stackItem[T comparable] struct {
	Node       *Node[T]
	ChildIndex int
}

// Insert is used to add or update a given key. The return provides
// the previous value and a bool indicating if any was set.
func (t *Txn[T]) Insert(k []byte, v T) T {
	if k == nil {
		k = []byte{}
	}

	stack := make([]*Node[T], 0, 10) // Preallocate some number of hops.
	var oldValue T
	n := &t.root
	for {
		nc := t.writeNode(*n)
		*n = nc
		stack = append(stack, nc)

		// Handle key exhaustion.
		if len(k) == 0 {
			oldValue = nc.value
			nc.value = v

			if oldValue == t.t {
				nc.cardinality++
				break
			}

			return oldValue
		}

		// Look for the edge.
		idx, child := nc.getEdge(k[0])

		// No edge, create one
		if child == nil {
			nc.addEdge(&Node[T]{
				revision:    t.revision,
				cardinality: 1,
				value:       v,
				prefix:      copyPrefix(k),
			})
			break
		}

		// Determine longest prefix of the search key on match.
		commonPrefix := longestPrefix(k, child.prefix)
		if commonPrefix == len(child.prefix) {
			k = k[commonPrefix:]
			n = &nc.edges[idx]
			continue
		}

		// Split the node.
		splitNode := &Node[T]{
			revision: t.revision,
			prefix:   copyPrefix(k[:commonPrefix]),
		}
		nc.replaceEdge(splitNode)

		// Restore the existing child node.
		modChild := t.writeNode(child)
		modChild.prefix = modChild.prefix[commonPrefix:]
		splitNode.addEdge(modChild)
		splitNode.cardinality = modChild.cardinality + 1

		// If the new key is a subset, add to this node.
		k = k[commonPrefix:]
		if len(k) == 0 {
			splitNode.value = v
			break
		}

		// Create a new edge for the node.
		splitNode.addEdge(&Node[T]{
			revision:    t.revision,
			cardinality: 1,
			value:       v,
			prefix:      copyPrefix(k),
		})
		break
	}

	for _, n := range slices.Backward(stack) {
		n.cardinality = 0
		if n.value != t.t {
			n.cardinality = 1
		}
		for _, ch := range n.edges {
			n.cardinality += ch.cardinality
		}
	}

	return oldValue
}

// Delete is used to delete a given key. Returns the old value if any,
// and a bool indicating if the key was set.
func (t *Txn[T]) Delete(k []byte) T {
	if k == nil {
		k = []byte{}
	}

	stack := make([]stackItem[T], 0, 10) // Preallocate some number of hops.
	stack = append(stack, stackItem[T]{
		Node: t.root,
	})

	n := t.root
	for {
		// Check for key exhaustion.
		if len(k) == 0 {
			if n.value == t.t {
				return t.t
			}
			break
		}

		// Look for an edge.
		var childIndex int
		childIndex, n = n.getEdge(k[0])
		if n == nil || !bytes.HasPrefix(k, n.prefix) {
			return t.t
		}
		k = k[len(n.prefix):]
		stack = append(stack, stackItem[T]{
			Node:       n,
			ChildIndex: childIndex,
		})
	}

	leafN := &stack[len(stack)-1]
	leafN.Node = t.writeNode(leafN.Node)
	oldValue := leafN.Node.value
	leafN.Node.value = t.t
	leafN.Node.cardinality--

	for i := range slices.Backward(stack[:len(stack)-1]) {
		item := &stack[i]
		item.Node = t.writeNode(item.Node)

		childItem := stack[i+1]
		if childItem.Node.value == t.t && len(childItem.Node.edges) == 0 {
			item.Node.delEdge(childItem.Node.prefix[0])
			if i > 0 && len(item.Node.edges) == 1 && item.Node.value == t.t {
				t.mergeChild(item.Node)
			}
		} else {
			item.Node.edges[childItem.ChildIndex] = childItem.Node
		}

		item.Node.cardinality = 0
		if item.Node.value != t.t {
			item.Node.cardinality = 1
		}
		for _, ch := range item.Node.edges {
			item.Node.cardinality += ch.cardinality
		}
	}

	t.root = stack[0].Node

	return oldValue
}

// Commit is used to finalize the transaction and return a new tree.
func (t *Txn[T]) Commit() *Node[T] {
	return t.root
}

// Clone makes an independent copy of the transaction. The new transaction does not track any nodes and has
// TrackMutate turned off. The cloned transaction will contain any uncommitted writes in the original transaction
// but further mutations to either will be independent and result in different radix trees on Commit.
// A cloned transaction may be passed to another goroutine and mutated there independently however each transaction
// may only be mutated in a single thread.
func (t *Txn[T]) Clone() *Txn[T] {
	t.revision++
	return &Txn[T]{
		revision: t.revision,
		root:     t.root,
	}
}

// writeNode returns a node to be modified, if the current node has already been
// modified during the course of the transaction, it is used in-place. Set
// forLeafUpdate to true if you are getting a write node to update the leaf,
// which will set leaf mutation tracking appropriately as well.
func (t *Txn[T]) writeNode(n *Node[T]) *Node[T] {
	if n.revision == t.revision {
		return n
	}

	// Copy the existing node. If you have set forLeafUpdate it will be
	// safe to replace this leaf with another after you get your node for
	// writing. You MUST replace it, because the channel associated with
	// this leaf will be closed when this transaction is committed.
	nc := &Node[T]{
		revision:    t.revision,
		cardinality: n.cardinality,
		value:       n.value,
		prefix:      n.prefix,
	}
	if len(n.edges) != 0 {
		// +2 is for possible new edges, to avoid slice growing later
		nc.edges = make([]*Node[T], len(n.edges), len(n.edges)+2)
		copy(nc.edges, n.edges)
	}

	return nc
}

// mergeChild is called to collapse the given node with its child. This is only
// called when the given node is not a leaf and has a single edge.
func (t *Txn[T]) mergeChild(n *Node[T]) {
	// Mark the child node as being mutated since we are about to abandon
	// it. We don't need to mark the leaf since we are retaining it if it
	// is there.
	child := n.edges[0]

	// Merge the nodes.
	n.prefix = concatPrefixes(n.prefix, child.prefix)
	n.value = child.value
	n.cardinality = child.cardinality
	if len(child.edges) != 0 {
		n.edges = make([]*Node[T], len(child.edges))
		copy(n.edges, child.edges)
	} else {
		n.edges = nil
	}
}

func longestPrefix(k1, k2 []byte) int {
	l := len(k1)
	if l2 := len(k2); l2 < l {
		l = l2
	}
	var i int
	//nolint:intrange
	for i = 0; i < l; i++ {
		if k1[i] != k2[i] {
			break
		}
	}
	return i
}

func concatPrefixes(a, b []byte) []byte {
	c := make([]byte, len(a)+len(b))
	copy(c[copy(c, a):], b)
	return c
}

func copyPrefix(prefix []byte) []byte {
	c := make([]byte, len(prefix))
	copy(c, prefix)
	return c
}

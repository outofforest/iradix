package iradix

import (
	"maps"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInsertDelete(t *testing.T) {
	t.Parallel()

	ops(t, NewTxn(New[int]()), map[string]int{},
		oi("BAA", "CCC", "BCC", "BBB", "AAA"),
		od("CCC", "BCC", "BBB"),
		oi("ABA", "CAC", "BDD", "AAA", "BBB"),
		od("AAA", "ABA", "BBB"),
		oi("DDD", "DDA", "DAA"),
		od("DAA", "DDD"),
		oi("E", "EBB"),
		oi("EB"),
		od("E"),
		oi("FAB", "FAC", "FBB"),
		od("FBB"),
		oi("GAA", "GAB"),
		od("GAA"),
		oi("H", "HA", "HAAA", "HAAAA", "HAA"),
		od("HAAAAAAAAA", "HA", "HAAAA", "HAAA"),
		od("ZZZ"),
	)
}

func TestInsertDeleteFuzz(t *testing.T) {
	t.Parallel()

	for range 5 {
		ops(t, NewTxn(New[int]()), map[string]int{},
			oi(randomKeys()...),
			od(randomKeys()...),
			oi(randomKeys()...),
			od(randomKeys()...),
			oi(randomKeys()...),
			od(randomKeys()...),
			oi(randomKeys()...),
		)
	}
}

func TestInsertDeleteNil(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi("BAA", "CCC", "BCC", "BBB", "AAA"),
	)
	requireT.Zero(txn.Insert(nil, 100))
	requireT.Equal(100, txn.Get(nil))
	requireT.Equal(100, txn.Delete(nil))
	requireT.Zero(txn.Get(nil))
}

func TestInsertDeleteNodeWithoutValue(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi("BAA", "CCC", "BCC", "BBB", "AAA"),
	)
	requireT.Zero(txn.Delete([]byte("B")))
	requireT.Equal(1, txn.Get([]byte("BAA")))
	requireT.Equal(3, txn.Get([]byte("BCC")))
	requireT.Equal(4, txn.Get([]byte("BBB")))
}

func TestTransactionIndependence(t *testing.T) {
	t.Parallel()

	txn1, m1 := ops(t, NewTxn(New[int]()), map[string]int{},
		oi("BAA", "CCC", "BCC", "BBB", "AAA"),
		od("CCC", "BCC", "BBB"),
		oi("ABA", "CAC", "BDD", "AAA", "BBB"),
		od("AAA", "ABA", "BBB"),
		oi("DDD", "DDA", "DAA"),
		od("DAA", "DDD"),
		oi("E", "EBB"),
		oi("EB"),
		od("E"),
	)
	r1 := txn1.Commit()

	txn2, m2 := ops(t, NewTxn(r1), maps.Clone(m1),
		oi("ZZZ", "ZAA"),
		od("EB", "DAA"),
	)

	verify(t, txn1, m1)
	verify(t, txn2, m2)
}

type opFunc func(t *testing.T, txn *Txn[int], m map[string]int)

func ops(t *testing.T, txn *Txn[int], m map[string]int, fs ...opFunc) (*Txn[int], map[string]int) {
	for _, f := range fs {
		m2 := maps.Clone(m)
		txn2 := txn.Clone()
		f(t, txn2, m2)

		verify(t, txn, m)
		verify(t, txn2, m2)

		m = m2
		txn = txn2
	}

	return txn, m
}

func verify(t *testing.T, txn *Txn[int], m map[string]int) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	root := txn.Root()
	it := root.Iterator()
	pos := it.Position()
	for i, k := range keys {
		v := it.Next()
		require.Equal(t, pos+uint64(i)+1, it.Position())
		require.Equal(t, m[k], v)
		require.Equal(t, m[k], txn.Get([]byte(k)))
	}
	require.Zero(t, it.Next())

	stack := []*Node[int]{root}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		stack = append(stack, n.edges...)

		var expectedCardinality uint64
		if n.value != 0 {
			expectedCardinality++
		}
		for _, ch := range n.edges {
			expectedCardinality += ch.cardinality
		}
		require.Equal(t, expectedCardinality, n.cardinality)
	}
}

func oi(keys ...string) opFunc {
	return func(t *testing.T, txn *Txn[int], m map[string]int) {
		oldM := maps.Clone(m)
		for i, k := range keys {
			m[k] = i + 1
		}

		for _, k := range keys {
			require.Equal(t, oldM[k], txn.Insert([]byte(k), m[k]))
			oldM[k] = m[k]
		}
	}
}

func od(keys ...string) opFunc {
	return func(t *testing.T, txn *Txn[int], m map[string]int) {
		oldM := maps.Clone(m)
		for _, k := range keys {
			delete(m, k)
		}

		for _, k := range keys {
			require.Equal(t, oldM[k], txn.Delete([]byte(k)))
			delete(oldM, k)
		}
	}
}

func randomKeys() []string {
	res := make([]string, 300)
	for i := range cap(res) {
		const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		key := make([]byte, 3)
		for j := range cap(key) {
			key[j] = letters[rand.Intn(len(letters))]
		}
		res[i] = string(key)
	}
	return res
}

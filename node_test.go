package iradix

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeGet(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi("BAA", "CCC", "BCC", "BBB", "AAA"),
	)
	root := txn.Commit()
	requireT.Equal(2, root.Get([]byte("CCC")))
	requireT.Equal(4, root.Get([]byte("BBB")))
	requireT.Equal(0, root.Get([]byte("BDD")))
	requireT.Equal(0, root.Get([]byte("CDD")))
	requireT.Equal(0, root.Get([]byte("ZZZ")))
}

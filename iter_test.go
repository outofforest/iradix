package iradix

import (
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIteratorSeekPrefix(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"AAAA", "AABB", "AABC", "AABCC", "AABCCC", "AABCCD", "AABCCDE", "AABCCDF", "AABCCDG", "AABCCDH",
		"AABCCDHI", "AABCCDHIJ", "AABCCDHIK", "AABCCDHIL", "X",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekPrefix([]byte("A"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys[:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AAAB"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, nil)

	it = root.Iterator()
	it.SeekPrefix([]byte("B"))
	requireT.EqualValues(14, it.Position())
	verifyIterator(t, root, it, nil)

	it = root.Iterator()
	it.SeekPrefix([]byte("AA"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys[:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AAAA"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, []string{"AAAA"})

	it = root.Iterator()
	it.SeekPrefix([]byte("AAB"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABB"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, []string{"AABB"})

	it = root.Iterator()
	it.SeekPrefix([]byte("AABC"))
	requireT.EqualValues(2, it.Position())
	verifyIterator(t, root, it, keys[2:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCC"))
	requireT.EqualValues(3, it.Position())
	verifyIterator(t, root, it, keys[3:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCC"))
	requireT.EqualValues(4, it.Position())
	verifyIterator(t, root, it, []string{"AABCCC"})

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCD"))
	requireT.EqualValues(5, it.Position())
	verifyIterator(t, root, it, keys[5:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDH"))
	requireT.EqualValues(9, it.Position())
	verifyIterator(t, root, it, keys[9:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDHI"))
	requireT.EqualValues(10, it.Position())
	verifyIterator(t, root, it, keys[10:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDHIJ"))
	requireT.EqualValues(11, it.Position())
	verifyIterator(t, root, it, []string{"AABCCDHIJ"})

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDHIL"))
	requireT.EqualValues(13, it.Position())
	verifyIterator(t, root, it, []string{"AABCCDHIL"})

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDHILZ"))
	requireT.EqualValues(14, it.Position())
	verifyIterator(t, root, it, nil)
}

func TestIteratorSeekLowerBound1(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"BBBB", "BBDD", "BBDF", "BBDFF", "BBDFFF", "BBDFFH", "BBDFFJ", "BBDFFJK", "BBDFFJKK", "BBDFFJKM",
		"CCD", "CCDBAA", "CCDBAB", "CCDBB", "CCDBBA", "CCDBBB",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte("A"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)

	it = root.Iterator()
	it.SeekLowerBound([]byte("AAAA"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)

	it = root.Iterator()
	it.SeekLowerBound([]byte("B"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBBB"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBBBB"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBC"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBD"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDA"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDD"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDE"))
	requireT.EqualValues(2, it.Position())
	verifyIterator(t, root, it, keys[2:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFE"))
	requireT.EqualValues(4, it.Position())
	verifyIterator(t, root, it, keys[4:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFF"))
	requireT.EqualValues(4, it.Position())
	verifyIterator(t, root, it, keys[4:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFI"))
	requireT.EqualValues(6, it.Position())
	verifyIterator(t, root, it, keys[6:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFZ"))
	requireT.EqualValues(10, it.Position())
	verifyIterator(t, root, it, keys[10:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFJKJ"))
	requireT.EqualValues(8, it.Position())
	verifyIterator(t, root, it, keys[8:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("BBDFFJKN"))
	requireT.EqualValues(10, it.Position())
	verifyIterator(t, root, it, keys[10:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("CCDA"))
	requireT.EqualValues(11, it.Position())
	verifyIterator(t, root, it, keys[11:])

	it = root.Iterator()
	it.SeekLowerBound([]byte("CCE"))
	requireT.EqualValues(16, it.Position())
	verifyIterator(t, root, it, nil)
}

func TestIteratorSeekLowerBound2(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"BB", "BC",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte("AC"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)
}

func TestIteratorSeekLowerBound3(t *testing.T) {
	t.Parallel()

	keys := []string{
		"aaaba", "aabaa", "aabab", "aabcb", "aacca", "abaaa", "abacb", "abbcb", "abcaa", "abcba", "abcbb", "acaaa",
		"acaab", "acaac", "acaca", "acacb", "acbaa", "acbbb", "acbcc", "accca", "babaa", "babcc", "bbaaa", "bbacc",
		"bbbab", "bbbac", "bbbcc", "bbcab", "bbcca", "bbccc", "bcaac", "bcbca", "bcbcc", "bccac", "bccbc", "bccca",
		"caaab", "caacc", "cabac", "cabbb", "cabbc", "cabcb", "cacac", "cacbc", "cacca", "cbaba", "cbabb", "cbabc",
		"cbbaa", "cbbab", "cbbbc", "cbcbb", "cbcbc", "cbcca", "ccaaa", "ccabc", "ccaca", "ccacc", "ccbac", "cccaa",
		"cccac", "cccca",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte("cbacb"))
	verifyIterator(t, root, it, []string{
		"cbbaa", "cbbab", "cbbbc", "cbcbb", "cbcbc", "cbcca", "ccaaa", "ccabc", "ccaca", "ccacc", "ccbac", "cccaa",
		"cccac", "cccca",
	})
}

func TestIteratorSeekLowerBound4(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"GC",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte(""))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)
}

func TestIteratorSeekLowerBound5(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"", "BB", "BC", "CC", "DE",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte(""))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys)
}

func TestIteratorSeekLowerBound6(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"A", "F", "FO", "FOO", "FOOO", "Z",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte("F"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])
}

func TestIteratorSeekLowerBound7(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"A", "BCCDD", "BCCEE",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekLowerBound([]byte("BCC"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:])
}

func TestIteratorSeekLowerBoundFuzz(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	for range 10 {
		keys := randomKeys()
		search := keys[0]
		keys = keys[1:]
		sort.Strings(keys)

		txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
			oi(keys...),
		)
		root := txn.Commit()

		expectedKeys := findGreaterOrEqualKeys(search, keys)
		it := root.Iterator()
		it.SeekLowerBound([]byte(search))
		requireT.EqualValues(len(uniqueKeys(keys))-len(expectedKeys), it.Position())
		verifyIterator(t, root, it, expectedKeys)
	}
}

func TestIteratorSeekPrefixAndLowerBound(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"AAAA", "AABB", "AABC", "AABCC", "AABCCC", "AABCCD", "AABCCDE", "AABCCDF", "AABCCDG", "AABCCDH",
		"AABCCDHI", "AABCCDHIJ", "AABCCDHIK", "AABCCDHIL", "X",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	it := root.Iterator()
	it.SeekPrefix([]byte("A"))
	it.SeekLowerBound([]byte("A"))
	requireT.Zero(it.Position())
	verifyIterator(t, root, it, keys[:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("A"))
	it.SeekLowerBound([]byte("AB"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("A"))
	it.SeekLowerBound([]byte("B"))
	requireT.EqualValues(14, it.Position())
	verifyIterator(t, root, it, nil)

	it = root.Iterator()
	it.SeekPrefix([]byte("AA"))
	it.SeekLowerBound([]byte("B"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, keys[1:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AAAA"))
	it.SeekLowerBound([]byte("B"))
	requireT.EqualValues(1, it.Position())
	verifyIterator(t, root, it, nil)

	it = root.Iterator()
	it.SeekPrefix([]byte("AAB"))
	it.SeekLowerBound([]byte("C"))
	requireT.EqualValues(2, it.Position())
	verifyIterator(t, root, it, keys[2:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABC"))
	it.SeekLowerBound([]byte("CC"))
	requireT.EqualValues(4, it.Position())
	verifyIterator(t, root, it, keys[4:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCC"))
	it.SeekLowerBound([]byte("D"))
	requireT.EqualValues(5, it.Position())
	verifyIterator(t, root, it, keys[5:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCD"))
	it.SeekLowerBound([]byte("F"))
	requireT.EqualValues(7, it.Position())
	verifyIterator(t, root, it, keys[7:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDH"))
	it.SeekLowerBound([]byte("IJ"))
	requireT.EqualValues(11, it.Position())
	verifyIterator(t, root, it, keys[11:14])

	it = root.Iterator()
	it.SeekPrefix([]byte("AABCCDH"))
	it.SeekLowerBound([]byte("IM"))
	requireT.EqualValues(14, it.Position())
	verifyIterator(t, root, it, nil)

	it = root.Iterator()
	it.SeekPrefix([]byte("Z"))
	it.SeekLowerBound([]byte("A"))
	requireT.EqualValues(15, it.Position())
	verifyIterator(t, root, it, nil)
}

func TestIteratorForwardBackward(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"AAAA", "AABB", "AABC", "AABCC", "AABCCC", "AABCCD", "AABCCDE", "AABCCDF", "AABCCDG", "AABCCDH",
		"AABCCDHI", "AABCCDHIJ", "AABCCDHIK", "AABCCDHIL", "X",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	for i := uint64(0); i <= uint64(len(keys)); i++ {
		it := root.Iterator()
		it.Forward(i)
		requireT.Equal(i, it.Position())
		verifyIterator(t, root, it, keys[i:])

		for j := uint64(0); j <= i+1; j++ {
			it := root.Iterator()
			it.Forward(i)
			it.Backward(j)
			if j > i {
				requireT.Zero(it.Position())
				verifyIterator(t, root, it, keys)
			} else {
				requireT.Equal(i-j, it.Position())
				verifyIterator(t, root, it, keys[i-j:])
			}

			if j <= i {
				it := root.Iterator()
				it.Forward(i)
				it.Backward(j)
				it.Forward(j)
				requireT.Equal(i, it.Position())
				verifyIterator(t, root, it, keys[i:])
			}
		}
	}
}

func TestIteratorForwardBackwardSeekPrefix(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"AAAA", "AABB", "AABC", "AABCC", "AABCCC", "AABCCD", "AABCCDE", "AABCCDF", "AABCCDG", "AABCCDH",
		"AABCCDHI", "AABCCDHIJ", "AABCCDHIK", "AABCCDHIL", "X",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	keys = keys[2:14]
	for i := uint64(0); i <= uint64(len(keys)); i++ {
		it := root.Iterator()
		it.SeekPrefix([]byte("AABC"))
		it.Forward(i)
		requireT.Equal(2+i, it.Position())
		verifyIterator(t, root, it, keys[i:])

		for j := uint64(0); j <= i; j++ {
			it := root.Iterator()
			it.SeekPrefix([]byte("AABC"))
			it.Forward(i)
			it.Backward(j)
			requireT.Equal(2+i-j, it.Position())
			verifyIterator(t, root, it, keys[i-j:])

			if j <= i {
				it := root.Iterator()
				it.SeekPrefix([]byte("AABC"))
				it.Forward(i)
				it.Backward(j)
				it.Forward(j)
				requireT.Equal(2+i, it.Position())
				verifyIterator(t, root, it, keys[i:])
			}
		}
	}
}

func TestIteratorForwardBackwardSeekLowerBound(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	keys := []string{
		"AAAA", "AABB", "AABC", "AABCC", "AABCCC", "AABCCD", "AABCCDE", "AABCCDF", "AABCCDG", "AABCCDH",
		"AABCCDHI", "AABCCDHIJ", "AABCCDHIK", "AABCCDHIL", "X",
	}

	txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
		oi(keys...),
	)
	root := txn.Commit()

	keys = keys[2:]
	for i := uint64(0); i <= uint64(len(keys)); i++ {
		it := root.Iterator()
		it.SeekLowerBound([]byte("AABC"))
		it.Forward(i)
		requireT.Equal(2+i, it.Position())
		verifyIterator(t, root, it, keys[i:])

		for j := uint64(0); j <= i; j++ {
			it := root.Iterator()
			it.SeekLowerBound([]byte("AABC"))
			it.Forward(i)
			it.Backward(j)
			requireT.Equal(2+i-j, it.Position())
			verifyIterator(t, root, it, keys[i-j:])

			if j <= i {
				it := root.Iterator()
				it.SeekLowerBound([]byte("AABC"))
				it.Forward(i)
				it.Backward(j)
				it.Forward(j)
				requireT.Equal(2+i, it.Position())
				verifyIterator(t, root, it, keys[i:])
			}
		}
	}
}

func TestIteratorForwardBackwardSeekLowerBoundFuzz(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)

	for range 5 {
		keys := randomKeys()
		search := keys[0]
		keys = keys[1:]
		sort.Strings(keys)

		txn, _ := ops(t, NewTxn(New[int]()), map[string]int{},
			oi(keys...),
		)
		root := txn.Commit()

		origKeys := keys
		keys = findGreaterOrEqualKeys(search, keys)
		offset := uint64(len(uniqueKeys(origKeys)) - len(keys))
		for i := uint64(0); i <= uint64(len(keys)); i++ {
			it := root.Iterator()
			it.SeekLowerBound([]byte(search))
			it.Forward(i)
			requireT.Equal(offset+i, it.Position())
			verifyIterator(t, root, it, keys[i:])

			for j := uint64(0); j <= i; j++ {
				it := root.Iterator()
				it.SeekLowerBound([]byte(search))
				it.Forward(i)
				it.Backward(j)
				requireT.Equal(offset+i-j, it.Position())
				verifyIterator(t, root, it, keys[i-j:])
			}
		}
	}
}

func verifyIterator(t *testing.T, root *Node[int], it *Iterator[int], keys []string) {
	m := map[string]struct{}{}
	ks := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, exists := m[k]; !exists {
			m[k] = struct{}{}
			ks = append(ks, k)
		}
	}

	for _, k := range ks {
		v := it.Next()
		require.Equal(t, root.Get([]byte(k)), v)
	}
	require.Zero(t, it.Next())
}

func findGreaterOrEqualKeys(search string, keys []string) []string {
	m := map[string]struct{}{}
	res := make([]string, 0, len(keys))
	for _, k := range keys {
		if strings.Compare(search, k) <= 0 {
			if _, exists := m[k]; !exists {
				m[k] = struct{}{}
				res = append(res, k)
			}
		}
	}
	return res
}

func uniqueKeys(keys []string) []string {
	m := map[string]struct{}{}
	res := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, exists := m[k]; !exists {
			res = append(res, k)
			m[k] = struct{}{}
		}
	}
	return res
}

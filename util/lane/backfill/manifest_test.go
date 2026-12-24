package backfill

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

func txids(seed byte, n int) []chainhash.Hash {
	out := make([]chainhash.Hash, n)
	for i := range out {
		out[i] = chainhash.Hash{seed, byte(i), byte(i >> 8)}
	}

	return out
}

func testHeader() Header {
	return Header{Segment: 1, First: 1_000_001, SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}}
}

func writeSample(t *testing.T, path string) lane.ConversionSegment {
	t.Helper()

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	b0, err := m.AppendBlock(700_000, 700_000, txids(1, 3))
	require.NoError(t, err)
	require.Equal(t, lane.ConversionBlock{Seq: 0, BlockID: 700_000, Height: 700_000, First: 1_000_001, Count: 3}, b0)

	b1, err := m.AppendBlock(700_001, 700_001, txids(2, 2))
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_004), b1.First)

	first, err := m.AppendSuffix(txids(3, 1))
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_006), first)

	seg, err := m.Finish()
	require.NoError(t, err)

	return seg
}

func TestManifestWriteAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "segment-1.manifest")
	seg := writeSample(t, path)

	require.Equal(t, uint32(1), seg.ID)
	require.Equal(t, uint64(1_000_001), seg.First)
	require.Equal(t, uint64(1_000_005), seg.PrefixLast)
	require.Equal(t, uint64(1_000_006), seg.Last)
	require.NotEqual(t, chainhash.Hash{}, seg.ManifestDigest)

	m, err := OpenManifest(path)
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	again, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, seg, again, "the digest is the same read back")
	require.Equal(t, testHeader(), m.Header())
	require.Len(t, m.Blocks(), 2)
	require.NoError(t, lane.CheckConversionBlocks(seg, m.Blocks()))

	got, err := m.BlockTxIDs(1)
	require.NoError(t, err)
	require.Equal(t, txids(2, 2), got)

	suffix, first, err := m.SuffixTxIDs()
	require.NoError(t, err)
	require.Equal(t, txids(3, 1), suffix)
	require.Equal(t, uint64(1_000_006), first)

	_, err = m.AppendBlock(1, 800_000, nil)
	require.Error(t, err, "a finished manifest is immutable")

	_, err = m.BlockTxIDs(2)
	require.Error(t, err)
}

func TestManifestCutsOnlyAPartialLastRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 4))
	require.NoError(t, err)
	_, err = m.AppendBlock(11, 11, txids(2, 4))
	require.NoError(t, err)
	require.NoError(t, m.Close())

	full, err := os.ReadFile(path)
	require.NoError(t, err)

	// A crash part-way through the second block record.
	require.NoError(t, os.WriteFile(path, full[:len(full)-20], 0o600))

	_, err = OpenManifest(path)
	require.Error(t, err, "reading refuses a partial record and cuts nothing")

	torn, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Len(t, torn, len(full)-20)

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1, "the torn record is dropped")

	// Resuming writes it again in the same place.
	b, err := m.AppendBlock(11, 11, txids(2, 4))
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_005), b.First)
	require.NoError(t, m.Close())

	again, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, full, again)
}

func TestManifestRefusesDamage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")
	writeSample(t, path)

	full, err := os.ReadFile(path)
	require.NoError(t, err)

	// Flip a txid byte inside the first block record: its CRC no longer matches and more records
	// follow it, so this is damage, not a torn tail.
	damaged := append([]byte{}, full...)
	damaged[5+frameHead+headerPayload+frameTail+frameHead+blockFixed+3] ^= 0xFF
	require.NoError(t, os.WriteFile(path, damaged, 0o600))

	_, err = OpenManifest(path)
	require.Error(t, err)
	_, err = ResumeManifest(path)
	require.Error(t, err)

	// A flipped bit in the first block record's length field is damage, not a torn tail: nothing
	// after it is cut.
	lengthHit := append([]byte{}, full...)
	lengthHit[5+frameHead+headerPayload+frameTail+8] ^= 0x01
	require.NoError(t, os.WriteFile(path, lengthHit, 0o600))

	_, err = ResumeManifest(path)
	require.Error(t, err)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, lengthHit, after, "no committed record is cut")

	require.NoError(t, os.WriteFile(path, append([]byte("XXXX"), full[4:]...), 0o600))
	_, err = OpenManifest(path)
	require.Error(t, err, "wrong magic")

	_, err = CreateManifest(filepath.Join(t.TempDir(), "x"), Header{Segment: 1, First: lane.BackfillSlotSentinel})
	require.Error(t, err, "position 1 is reserved")

	existing := filepath.Join(t.TempDir(), "exists")
	require.NoError(t, os.WriteFile(existing, nil, 0o600))
	_, err = CreateManifest(existing, testHeader())
	require.Error(t, err, "never overwrites a manifest")
	require.Empty(t, tempFiles(t, existing), "a refused create removes its own temporary file")
}

func TestManifestRefusesFallingHeight(t *testing.T) {
	m, err := CreateManifest(filepath.Join(t.TempDir(), "m"), testHeader())
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	_, err = m.AppendBlock(5, 100, txids(1, 1))
	require.NoError(t, err)
	_, err = m.AppendBlock(6, 100, txids(2, 1))
	require.Error(t, err)

	_, err = m.Segment()
	require.Error(t, err, "not finished")
}

// craft builds a manifest whose records all carry good CRCs, so only the loader's own checks can
// refuse it.
func craft(records ...[]byte) []byte {
	out := append([]byte(manifestMagic), manifestVersion)

	for _, r := range records {
		head := append([]byte{r[0]}, binary.LittleEndian.AppendUint64(nil, uint64(len(r)-1))...)
		head = binary.LittleEndian.AppendUint32(head, crc32.Checksum(head, crcTable))

		body := crc32.New(crcTable)
		body.Write(head[:9])
		body.Write(r[1:])

		out = append(out, head...)
		out = append(out, r[1:]...)
		out = binary.LittleEndian.AppendUint32(out, body.Sum32())
	}

	return out
}

func headerRecord() []byte {
	r := []byte{recordHeader}
	r = binary.LittleEndian.AppendUint32(r, 1)
	r = binary.LittleEndian.AppendUint64(r, 1_000_001)
	r = binary.LittleEndian.AppendUint32(r, 900_000)

	return append(r, make([]byte, 32)...)
}

func blockRecord(count uint64, txids int) []byte {
	r := []byte{recordBlock}
	r = binary.LittleEndian.AppendUint32(r, 0)
	r = binary.LittleEndian.AppendUint32(r, 7)
	r = binary.LittleEndian.AppendUint32(r, 700_000)
	r = binary.LittleEndian.AppendUint64(r, 1_000_001)
	r = binary.LittleEndian.AppendUint64(r, count)

	return append(r, make([]byte, txids*chainhash.HashSize)...)
}

func suffixRecord(first, count uint64, txids int) []byte {
	r := []byte{recordSuffix}
	r = binary.LittleEndian.AppendUint64(r, first)
	r = binary.LittleEndian.AppendUint64(r, count)

	return append(r, make([]byte, txids*chainhash.HashSize)...)
}

func TestManifestRefusesRecordsThatDisagreeWithThemselves(t *testing.T) {
	dir := t.TempDir()

	good := craft(headerRecord(), blockRecord(2, 2), suffixRecord(1_000_003, 1, 1))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "good"), good, 0o600))

	m, err := OpenManifest(filepath.Join(dir, "good"))
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1)
	require.NoError(t, m.Close())

	for name, b := range map[string][]byte{
		"count above its txids":     craft(headerRecord(), blockRecord(1<<40, 0)),
		"count below its txids":     craft(headerRecord(), blockRecord(1, 2)),
		"suffix at the wrong start": craft(headerRecord(), blockRecord(2, 2), suffixRecord(1_000_004, 1, 1)),
		"suffix count wrong":        craft(headerRecord(), blockRecord(2, 2), suffixRecord(1_000_003, 2, 1)),
		"block before header":       craft(blockRecord(2, 2)),
		"block after the end":       craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_002, 1_000_002), blockRecord(0, 0)),
		"suffix after the end":      craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_002, 1_000_002), suffixRecord(1_000_003, 0, 0)),
	} {
		path := filepath.Join(dir, "bad")
		require.NoError(t, os.WriteFile(path, b, 0o600))

		_, err := ResumeManifest(path)
		require.Error(t, err, name)
	}

	ended := craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_002, 1_000_002))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ended"), ended, 0o600))

	m, err = OpenManifest(filepath.Join(dir, "ended"))
	require.NoError(t, err)
	require.True(t, m.Finished(), "the same file without the record after the end loads")
	require.NoError(t, m.Close())
}

// Each of these files fails one load check and would load without it, so each case names the
// error that check gives.
func TestManifestLoadChecksEachRecordAgainstTheOnesBefore(t *testing.T) {
	dir := t.TempDir()

	secondBlock := blockRecord(1, 1)
	binary.LittleEndian.PutUint32(secondBlock[1:], 1) // Seq 1 where block 0 belongs; First is right

	for name, c := range map[string]struct {
		file []byte
		want string
	}{
		"block before the header":  {craft(blockRecord(2, 2)), "out of order"},
		"a second header":          {craft(headerRecord(), headerRecord()), "out of order"},
		"block with the wrong seq": {craft(headerRecord(), secondBlock), "does not follow"},
		"end with a wrong prefix":  {craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_001, 1_000_002)), "end says"},
		"end with a wrong last":    {craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_002, 1_000_003)), "end says"},
	} {
		path := filepath.Join(dir, "bad")
		require.NoError(t, os.WriteFile(path, c.file, 0o600))

		_, err := ResumeManifest(path)
		require.ErrorContains(t, err, c.want, name)
	}
}

// A manifest finished without a suffix refuses a later block or suffix, whether finished in this
// process or loaded finished. No other check stops either: the block would follow the last one and
// the suffix would fit the lane. A manifest with no suffix has no suffix txids to read.
func TestManifestRefusesAppendsOnceFinished(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)

	_, err = m.AppendBlock(10, 10, txids(1, 2))
	require.NoError(t, err)

	_, _, err = m.SuffixTxIDs()
	require.ErrorContains(t, err, "has no suffix")

	_, err = m.Finish()
	require.NoError(t, err)

	check := func(m *Manifest) {
		_, err := m.AppendBlock(11, 11, txids(2, 1))
		require.ErrorContains(t, err, "is complete")

		_, err = m.AppendSuffix(txids(3, 1))
		require.ErrorContains(t, err, "already has its suffix")
	}

	check(m)
	require.NoError(t, m.Close())

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.True(t, m.Finished())
	check(m)
	require.NoError(t, m.Close())
}

func endRecord(prefixLast, last uint64) []byte {
	r := []byte{recordEnd}
	r = binary.LittleEndian.AppendUint64(r, prefixLast)

	return binary.LittleEndian.AppendUint64(r, last)
}

// A last record whose length reaches exactly to the end of the file but whose body fails its CRC
// is what a crash leaves when the payload was only partly written to disk: ResumeManifest cuts it
// and keeps every record before it, and OpenManifest refuses it.
func TestManifestCutsALastRecordWhoseBodyFailsItsCRC(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 4))
	require.NoError(t, err)
	_, err = m.AppendBlock(11, 11, txids(2, 4))
	require.NoError(t, err)
	require.NoError(t, m.Close())

	full, err := os.ReadFile(path)
	require.NoError(t, err)

	damaged := append([]byte{}, full...)
	damaged[len(damaged)-frameTail-5] ^= 0xFF // a txid byte of the last record
	require.NoError(t, os.WriteFile(path, damaged, 0o600))

	_, err = OpenManifest(path)
	require.Error(t, err)

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1)
	require.NoError(t, m.Close())

	cut, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Less(t, len(cut), len(full))
	require.Equal(t, full[:len(cut)], cut)
}

// A manifest that assigns no position finishes as an empty segment, Last = First-1, as a store
// synced at shadow records. A resume finds the same segment and digest, and a second manifest with
// the same header has the same digest, so a run that lost its file records the same segment.
func TestManifestFinishesAnEmptySegment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m")
	h := testHeader()

	m, err := CreateManifest(path, h)
	require.NoError(t, err)

	seg, err := m.Finish()
	require.NoError(t, err)
	require.Equal(t, h.First, seg.First)
	require.Equal(t, h.First-1, seg.PrefixLast)
	require.Equal(t, h.First-1, seg.Last)
	require.NotEqual(t, chainhash.Hash{}, seg.ManifestDigest)

	_, err = m.AppendBlock(10, 10, txids(1, 2))
	require.Error(t, err, "nothing follows the end record")
	require.NoError(t, m.Close())

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.True(t, m.Finished())

	again, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, seg, again)
	require.NoError(t, m.Close())

	other, err := CreateManifest(filepath.Join(dir, "other"), h)
	require.NoError(t, err)

	otherSeg, err := other.Finish()
	require.NoError(t, err)
	require.Equal(t, seg, otherSeg)
	require.NoError(t, other.Close())

	// A segment that is not valid is refused before the end record is written. No header the
	// writer accepts makes one, so the test spoils the header held in memory.
	bad, err := CreateManifest(filepath.Join(dir, "bad"), h)
	require.NoError(t, err)

	bad.header.Segment = 0

	_, err = bad.Finish()
	require.Error(t, err)
	require.False(t, bad.Finished())
	require.NoError(t, bad.Close())

	bad, err = ResumeManifest(filepath.Join(dir, "bad"))
	require.NoError(t, err)
	require.False(t, bad.Finished(), "no end record reached the disk")
	require.NoError(t, bad.Close())
}

// A write that fails leaves the manifest refusing every later append, even once the disk would
// take it, so a retry cannot write a second copy of a record that may already be there. Resuming
// reloads the file and appends again.
func TestManifestRefusesAppendsAfterAFailedWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 2))
	require.NoError(t, err)

	require.NoError(t, m.f.Close())

	_, err = m.AppendBlock(11, 11, txids(2, 2))
	require.Error(t, err, "the file is closed")

	// The disk is writable again, but this Manifest no longer knows what is on it.
	m.f, err = os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)

	_, err = m.AppendBlock(11, 11, txids(2, 2))
	require.Error(t, err)
	_, err = m.AppendSuffix(nil)
	require.Error(t, err)
	_, err = m.Finish()
	require.Error(t, err)
	require.NoError(t, m.Close())

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1)

	b, err := m.AppendBlock(11, 11, txids(2, 2))
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_003), b.First)
	require.NoError(t, m.Close())
}

// tempFiles lists the temporary files CreateManifest could leave beside path.
func tempFiles(t *testing.T, path string) []string {
	t.Helper()

	names, err := filepath.Glob(path + ".*.tmp")
	require.NoError(t, err)

	return names
}

// Creating a manifest writes it to a temporary file of its own and links it into place: a file an
// earlier crash left at a temporary-looking name is not touched, this call leaves no temporary
// file behind, and an existing manifest is never replaced.
func TestManifestCreateIsAllOrNothing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m")

	// Files an earlier crash could have left at temporary names.
	stale := make([]byte, 4096)
	require.NoError(t, os.WriteFile(path+".tmp", stale, 0o600))
	require.NoError(t, os.WriteFile(path+".123.tmp", stale, 0o600))

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	require.NoError(t, m.Close())

	for _, name := range []string{path + ".tmp", path + ".123.tmp"} {
		kept, err := os.ReadFile(name)
		require.NoError(t, err)
		require.Equal(t, stale, kept, "%s is left as it was", name)
	}

	require.Equal(t, []string{path + ".123.tmp"}, tempFiles(t, path), "this call left no temporary file")

	m, err = OpenManifest(path)
	require.NoError(t, err, "the manifest holds a whole header and nothing of the stale file")
	require.Equal(t, testHeader(), m.Header())
	require.NoError(t, m.Close())

	before, err := os.ReadFile(path)
	require.NoError(t, err)

	_, err = CreateManifest(path, Header{Segment: 2, First: 5_000_000})
	require.Error(t, err)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "the existing manifest is untouched")
}

// A crash between linking a new manifest into place and removing its temporary name leaves two
// names for one file. Once that manifest is finished, creating it again must fail without
// emptying it through either name.
func TestManifestCreateLeavesAFinishedManifestAlone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "segment-1.manifest")

	seg := writeSample(t, path)

	require.NoError(t, os.Link(path, path+".tmp"))
	require.NoError(t, os.Link(path, path+".4242.tmp"))

	before, err := os.ReadFile(path)
	require.NoError(t, err)

	_, err = CreateManifest(path, testHeader())
	require.Error(t, err)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "the finished manifest is unchanged")

	m, err := OpenManifest(path)
	require.NoError(t, err)

	got, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, seg, got)
	require.NoError(t, m.Close())
}

// Creators racing for one path leave exactly one manifest, whole and holding the winner's header,
// and no temporary file.
func TestManifestConcurrentCreatorsLeaveOneManifest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	const creators = 8

	type result struct {
		header Header
		err    error
	}

	results := make(chan result, creators)

	var wg sync.WaitGroup

	for i := 0; i < creators; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			h := testHeader()
			h.SourceTipBlockID = uint32(1_000 + i)

			m, err := CreateManifest(path, h)
			if err == nil {
				err = m.Close()
			}

			results <- result{header: h, err: err}
		}(i)
	}

	wg.Wait()
	close(results)

	var winners []Header

	for r := range results {
		if r.err == nil {
			winners = append(winners, r.header)
		}
	}

	require.Len(t, winners, 1)

	m, err := OpenManifest(path)
	require.NoError(t, err)
	require.Equal(t, winners[0], m.Header())
	require.NoError(t, m.Close())

	require.Empty(t, tempFiles(t, path))
}

// FuzzOpenManifest loads arbitrary bytes as a manifest. Loading never panics, and a manifest that
// loads reads back every txid its records name, and loads again the same after a resume.
func FuzzOpenManifest(f *testing.F) {
	f.Add(craft(headerRecord(), blockRecord(2, 2), suffixRecord(1_000_003, 1, 1)))
	f.Add(craft(headerRecord(), blockRecord(2, 2), endRecord(1_000_002, 1_000_002)))
	f.Add(append([]byte(manifestMagic), manifestVersion))

	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "m")
		require.NoError(t, os.WriteFile(path, data, 0o600))

		m, err := OpenManifest(path)
		if err != nil {
			return
		}

		blocks := m.Blocks()

		for _, b := range blocks {
			ids, err := m.BlockTxIDs(b.Seq)
			require.NoError(t, err)
			require.Len(t, ids, int(b.Count))
		}

		if m.HasSuffix() {
			_, _, err = m.SuffixTxIDs()
			require.NoError(t, err)
		}

		require.NoError(t, m.Close())

		resumed, err := ResumeManifest(path)
		require.NoError(t, err, "a manifest that opens also resumes")
		require.Equal(t, blocks, resumed.Blocks())
		require.NoError(t, resumed.Close())
	})
}

var errInjected = errors.NewStorageError("injected fault")

// faultyFile is a manifest file whose writes or syncs fail on demand, and which counts its syncs.
type faultyFile struct {
	*os.File
	failWrite bool
	failSync  bool
	syncs     int
	// ops is each successful write and sync, in order: "w" for a write, "s" for a sync.
	ops string
}

func (f *faultyFile) WriteAt(b []byte, off int64) (int, error) {
	if f.failWrite {
		return 0, errInjected
	}

	n, err := f.File.WriteAt(b, off)
	if err == nil {
		f.ops += "w"
	}

	return n, err
}

func (f *faultyFile) Sync() error {
	f.syncs++

	if f.failSync {
		return errInjected
	}

	err := f.File.Sync()
	if err == nil {
		f.ops += "s"
	}

	return err
}

// withFaultyFiles makes every manifest CreateManifest opens write through a faultyFile, which
// faults configures, and returns the files made.
func withFaultyFiles(t *testing.T, faults faultyFile) *[]*faultyFile {
	t.Helper()

	made := &[]*faultyFile{}
	saved := wrapManifestFile

	wrapManifestFile = func(f *os.File) manifestFile {
		ff := &faultyFile{File: f, failWrite: faults.failWrite, failSync: faults.failSync}
		*made = append(*made, ff)

		return ff
	}

	t.Cleanup(func() { wrapManifestFile = saved })

	return made
}

// Every record is synced before the call that wrote it returns.
func TestManifestSyncsEveryRecord(t *testing.T) {
	made := withFaultyFiles(t, faultyFile{})

	m, err := CreateManifest(filepath.Join(t.TempDir(), "m"), testHeader())
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	// Each record's write is followed by its sync before the call returns: magic and header, then
	// one write and one sync per record, never a sync ahead of the write it should cover.
	f := (*made)[0]
	require.Equal(t, 1, f.syncs, "the header")
	require.Equal(t, "wws", f.ops)

	_, err = m.AppendBlock(10, 10, txids(1, 2))
	require.NoError(t, err)
	require.Equal(t, 2, f.syncs)
	require.Equal(t, "wwsws", f.ops)

	_, err = m.AppendSuffix(txids(2, 1))
	require.NoError(t, err)
	require.Equal(t, 3, f.syncs)
	require.Equal(t, "wwswsws", f.ops)

	_, err = m.Finish()
	require.NoError(t, err)
	require.Equal(t, 4, f.syncs)
	require.Equal(t, "wwswswsws", f.ops)
}

// A sync that fails after its write succeeded leaves a whole record on disk that the caller was
// told failed. The manifest then refuses every later write, even once syncs work again, so a retry
// cannot write the record a second time; resuming finds the one copy and carries on.
func TestManifestRefusesAppendsAfterAFailedSync(t *testing.T) {
	made := withFaultyFiles(t, faultyFile{})
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 2))
	require.NoError(t, err)

	f := (*made)[0]
	f.failSync = true

	_, err = m.AppendBlock(11, 11, txids(2, 2))
	require.Error(t, err)

	f.failSync = false

	_, err = m.AppendBlock(11, 11, txids(2, 2))
	require.Error(t, err, "the retry is refused")
	_, err = m.AppendSuffix(nil)
	require.Error(t, err)
	_, err = m.Finish()
	require.Error(t, err)
	require.NoError(t, m.Close())

	m, err = ResumeManifest(path)
	require.NoError(t, err)

	defer func() { require.NoError(t, m.Close()) }()

	blocks := m.Blocks()
	require.Len(t, blocks, 2, "the block whose sync failed is on disk once")
	require.Equal(t, uint32(11), blocks[1].BlockID)

	_, err = m.AppendSuffix(nil)
	require.NoError(t, err)
}

// A create whose header write fails leaves no manifest and no temporary file: the link comes after
// the header is written and synced.
func TestManifestCreateThatFailsLeavesNothing(t *testing.T) {
	for name, faults := range map[string]faultyFile{
		"write fails": {failWrite: true},
		"sync fails":  {failSync: true},
	} {
		withFaultyFiles(t, faults)

		path := filepath.Join(t.TempDir(), "m")

		_, err := CreateManifest(path, testHeader())
		require.Error(t, err, name)

		_, err = os.Lstat(path)
		require.True(t, os.IsNotExist(err), "%s: no manifest", name)
		require.Empty(t, tempFiles(t, path), "%s: no temporary file", name)
	}
}

// sampleNumber appends what writeSample appends, as the number function of WriteManifest.
func sampleNumber(m *Manifest) (lane.ConversionSegment, error) {
	if _, err := m.AppendBlock(700_000, 700_000, txids(1, 3)); err != nil {
		return lane.ConversionSegment{}, err
	}

	if _, err := m.AppendBlock(700_001, 700_001, txids(2, 2)); err != nil {
		return lane.ConversionSegment{}, err
	}

	if _, err := m.AppendSuffix(txids(3, 1)); err != nil {
		return lane.ConversionSegment{}, err
	}

	return m.Finish()
}

// WriteManifest writes the bytes and digest a record-by-record manifest has, with one sync, after
// the end record.
func TestWriteManifestMatchesCreateManifestAndSyncsOnce(t *testing.T) {
	dir := t.TempDir()
	want := writeSample(t, filepath.Join(dir, "ref"))
	made := withFaultyFiles(t, faultyFile{})
	path := filepath.Join(dir, "whole")

	seg, blocks, err := WriteManifest(path, testHeader(), sampleNumber)
	require.NoError(t, err)
	require.Equal(t, want, seg)
	require.Equal(t, 2, blocks)
	require.Empty(t, tempFiles(t, path))

	wantBytes, err := os.ReadFile(filepath.Join(dir, "ref"))
	require.NoError(t, err)
	gotBytes, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, wantBytes, gotBytes)

	require.Len(t, *made, 1)
	require.Equal(t, 1, (*made)[0].syncs)
	require.Equal(t, "wwwwwws", (*made)[0].ops, "magic, header, two blocks, suffix and end, then one sync")

	m, err := OpenManifest(path)
	require.NoError(t, err)

	got, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoError(t, m.Close())
}

// A failed write or sync, a number function that fails, one that does not finish the manifest and a
// header that is not valid each leave no manifest and no temporary file.
func TestWriteManifestThatFailsLeavesNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		faults faultyFile
		header *Header
		number func(*Manifest) (lane.ConversionSegment, error)
	}{
		"write fails": {faults: faultyFile{failWrite: true}, number: sampleNumber},
		"write fails mid-way": {number: func(m *Manifest) (lane.ConversionSegment, error) {
			m.f.(*faultyFile).failWrite = true
			return sampleNumber(m)
		}},
		"sync fails": {faults: faultyFile{failSync: true}, number: sampleNumber},
		"a header that is not valid": {header: &Header{Segment: 1, First: lane.BackfillSlotSentinel}, number: func(*Manifest) (lane.ConversionSegment, error) {
			require.FailNow(t, "number was called for a header that is not valid")

			return lane.ConversionSegment{}, nil
		}},
		"number fails": {number: func(m *Manifest) (lane.ConversionSegment, error) {
			_, err := m.AppendBlock(700_000, 700_000, txids(1, 3))
			require.NoError(t, err)

			return lane.ConversionSegment{}, errInjected
		}},
		"number does not finish": {number: func(m *Manifest) (lane.ConversionSegment, error) {
			_, err := m.AppendBlock(700_000, 700_000, txids(1, 3))
			require.NoError(t, err)

			return lane.ConversionSegment{}, nil
		}},
	} {
		withFaultyFiles(t, tc.faults)

		path := filepath.Join(t.TempDir(), "m")

		header := testHeader()
		if tc.header != nil {
			header = *tc.header
		}

		_, _, err := WriteManifest(path, header, tc.number)
		require.Error(t, err, name)

		_, err = os.Lstat(path)
		require.True(t, os.IsNotExist(err), "%s: no manifest", name)
		require.Empty(t, tempFiles(t, path), "%s: no temporary file", name)
	}
}

// A file already at path stays as it is, and the leftover temporary name of a finished manifest is
// unlinked without touching the manifest.
func TestWriteManifestDoesNotReplaceAFileAtPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")
	want := writeSample(t, path)

	require.NoError(t, os.Link(path, path+".7.tmp"))

	before, err := os.ReadFile(path)
	require.NoError(t, err)

	_, _, err = WriteManifest(path, testHeader(), sampleNumber)
	require.Error(t, err)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Empty(t, tempFiles(t, path), "the leftover name and this call's file are gone")

	m, err := OpenManifest(path)
	require.NoError(t, err)

	got, err := m.Segment()
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoError(t, m.Close())
}

// Before writing, WriteManifest removes the temporary files of a killed call that it can lock, and
// no other file: not one a running call holds, nor a name that only looks alike, nor a directory.
func TestWriteManifestRemovesOnlyTemporaryFilesItCanLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m[1]*")
	body := []byte("leftover")

	stale := path + ".123.tmp"
	running := path + ".456.tmp"
	kept := []string{path + ".tmp", path + ".789.keep", path + "x.1.tmp", filepath.Join(dir, "other.1.tmp")}

	for _, name := range append([]string{stale, running}, kept...) {
		require.NoError(t, os.WriteFile(name, body, 0o600))
	}

	require.NoError(t, os.Mkdir(path+".999.tmp", 0o700))

	holder, err := os.OpenFile(running, os.O_RDWR, 0)
	require.NoError(t, err)
	require.NoError(t, lockManifest(holder))

	_, _, err = WriteManifest(path, testHeader(), sampleNumber)
	require.NoError(t, err)

	_, err = os.Lstat(stale)
	require.True(t, os.IsNotExist(err), "a leftover it can lock is removed")

	for _, name := range append([]string{running}, kept...) {
		got, err := os.ReadFile(name)
		require.NoError(t, err, name)
		require.Equal(t, body, got, name)
	}

	info, err := os.Stat(path + ".999.tmp")
	require.NoError(t, err)
	require.True(t, info.IsDir())

	require.NoError(t, holder.Close())
}

// ReplaceManifest writes the new manifest whole before it touches the old file, then puts it in the
// old file's place; a failure leaves the old file as it was.
func TestReplaceManifestReplacesAnUnfinishedManifest(t *testing.T) {
	dir := t.TempDir()
	want := writeSample(t, filepath.Join(dir, "ref"))
	wantBytes, err := os.ReadFile(filepath.Join(dir, "ref"))
	require.NoError(t, err)

	path := filepath.Join(dir, "m")
	unfinished := func() *Manifest {
		require.NoError(t, os.RemoveAll(path))

		m, err := CreateManifest(path, testHeader())
		require.NoError(t, err)
		_, err = m.AppendBlock(700_000, 700_000, txids(1, 3))
		require.NoError(t, err)
		_, err = m.AppendBlock(700_001, 700_001, txids(2, 2))
		require.NoError(t, err)
		require.NoError(t, m.Close())

		// The second record cut in the middle of its payload.
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(path, info.Size()-20))

		old, err := ResumeManifest(path)
		require.NoError(t, err)

		return old
	}

	old := unfinished()
	before, err := os.ReadFile(path)
	require.NoError(t, err)

	_, _, err = ReplaceManifest(old, func(m *Manifest) (lane.ConversionSegment, error) {
		_, err := m.AppendBlock(700_000, 700_000, txids(1, 3))
		require.NoError(t, err)

		return lane.ConversionSegment{}, errInjected
	})
	require.ErrorIs(t, err, errInjected)

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "the old file is as it was")
	require.Empty(t, tempFiles(t, path))

	seg, blocks, err := ReplaceManifest(old, sampleNumber)
	require.NoError(t, err)
	require.Equal(t, want, seg)
	require.Equal(t, 2, blocks)
	require.NoError(t, old.Close())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, wantBytes, got)
	require.Empty(t, tempFiles(t, path))

	// A finished manifest, or one opened to read, is never replaced.
	finished, err := ResumeManifest(path)
	require.NoError(t, err)

	_, _, err = ReplaceManifest(finished, sampleNumber)
	require.Error(t, err)
	require.NoError(t, finished.Close())

	readOnly, err := OpenManifest(path)
	require.NoError(t, err)

	_, _, err = ReplaceManifest(readOnly, sampleNumber)
	require.Error(t, err)
	require.NoError(t, readOnly.Close())

	got, err = os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, wantBytes, got)
}

// A crash that leaves a record head and fewer bytes than its tail is a torn last record, which
// ResumeManifest cuts.
func TestManifestCutsAHeadWithoutItsTail(t *testing.T) {
	whole := craft(headerRecord(), blockRecord(2, 2))
	end := craft(endRecord(1_000_002, 1_000_002))[5:] // the end record's frame alone

	for extra := 0; extra < frameTail; extra++ {
		path := filepath.Join(t.TempDir(), "m")
		require.NoError(t, os.WriteFile(path, append(append([]byte{}, whole...), end[:frameHead+extra]...), 0o600))

		m, err := ResumeManifest(path)
		require.NoError(t, err, "%d bytes after the head", extra)
		require.Len(t, m.Blocks(), 1)
		require.False(t, m.Finished())
		require.NoError(t, m.Close())

		cut, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, whole, cut)
	}
}

// headerRecordAt is headerRecord starting at first.
func headerRecordAt(first uint64) []byte {
	r := []byte{recordHeader}
	r = binary.LittleEndian.AppendUint32(r, 1)
	r = binary.LittleEndian.AppendUint64(r, first)
	r = binary.LittleEndian.AppendUint32(r, 900_000)

	return append(r, make([]byte, 32)...)
}

// No record may run past the last position of the backfill lane, whether written or loaded, and
// no manifest starts with a segment or first position that could never be finished.
func TestManifestRefusesRunsPastTheLane(t *testing.T) {
	near := lane.MaxPosition - 1

	m, err := CreateManifest(filepath.Join(t.TempDir(), "m"), Header{Segment: 1, First: near})
	require.NoError(t, err)

	_, err = m.AppendBlock(10, 10, txids(1, 3))
	require.Error(t, err, "a block of three from the second-last position")
	_, err = m.AppendSuffix(txids(2, 3))
	require.Error(t, err, "a suffix of three from the second-last position")

	_, err = m.AppendSuffix(txids(2, 2))
	require.NoError(t, err, "two fit exactly")
	require.NoError(t, m.Close())

	dir := t.TempDir()

	block := []byte{recordBlock}
	block = binary.LittleEndian.AppendUint32(block, 0)
	block = binary.LittleEndian.AppendUint32(block, 7)
	block = binary.LittleEndian.AppendUint32(block, 700_000)
	block = binary.LittleEndian.AppendUint64(block, near)
	block = binary.LittleEndian.AppendUint64(block, 3)
	block = append(block, make([]byte, 3*chainhash.HashSize)...)

	segmentZero := headerRecordAt(1_000_001)
	binary.LittleEndian.PutUint32(segmentZero[1:], 0)

	for name, b := range map[string][]byte{
		"block past the lane":     craft(headerRecordAt(near), block),
		"suffix past the lane":    craft(headerRecordAt(near), suffixRecord(near, 3, 3)),
		"loaded header first 0":   craft(headerRecordAt(0)),
		"loaded header sentinel":  craft(headerRecordAt(lane.BackfillSlotSentinel)),
		"loaded header past lane": craft(headerRecordAt(lane.MaxPosition + 1)),
		"loaded header segment 0": craft(segmentZero),
	} {
		path := filepath.Join(dir, "bad")
		require.NoError(t, os.WriteFile(path, b, 0o600))

		_, err := OpenManifest(path)
		require.Error(t, err, name)
	}

	for name, h := range map[string]Header{
		"segment 0":         {Segment: 0, First: 1_000_001},
		"first past lane":   {Segment: 1, First: lane.MaxPosition + 1},
		"first is sentinel": {Segment: 1, First: lane.BackfillSlotSentinel},
	} {
		path := filepath.Join(dir, "h")

		_, err := CreateManifest(path, h)
		require.Error(t, err, name)

		_, err = os.Lstat(path)
		require.True(t, os.IsNotExist(err), "%s: nothing created", name)
	}
}

// A filesystem that grows a file before its data is durable can leave the last record as zero
// bytes after a crash. Resuming cuts it like any other partial last record; reading refuses it.
// A tail of non-zero bytes that fails its head CRC is damage, and nothing is cut.
func TestManifestCutsOnlyAZeroFilledLastRecord(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 4))
	require.NoError(t, err)
	require.NoError(t, m.Close())

	one, err := os.ReadFile(path)
	require.NoError(t, err)

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	_, err = m.AppendBlock(11, 11, txids(2, 4))
	require.NoError(t, err)
	require.NoError(t, m.Close())

	two, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Greater(t, len(two), len(one))

	zeroed := append(append([]byte{}, one...), make([]byte, len(two)-len(one))...)
	require.NoError(t, os.WriteFile(path, zeroed, 0o600))

	_, err = OpenManifest(path)
	require.Error(t, err, "reading refuses the zero-filled tail and cuts nothing")

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1, "the zero-filled record is dropped")
	require.NoError(t, m.Close())

	cut, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, one, cut)

	for name, tail := range map[string][]byte{
		"stale bytes":           append([]byte{recordBlock, 1, 2, 3}, make([]byte, len(two)-len(one)-4)...),
		"zero head, stale body": append(make([]byte, frameHead), append([]byte{9}, make([]byte, len(two)-len(one)-frameHead-1)...)...),
	} {
		bad := append(append([]byte{}, one...), tail...)
		require.NoError(t, os.WriteFile(path, bad, 0o600))

		_, err = ResumeManifest(path)
		require.Error(t, err, name)

		after, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, bad, after, "%s: nothing is cut", name)
	}
}

// The zero check reads the tail in 64 KiB pieces. A zero tail longer than one piece is cut, and
// one whose only non-zero byte lies past the first piece is refused with nothing cut.
func TestManifestScansAZeroTailToTheEnd(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)
	_, err = m.AppendBlock(10, 10, txids(1, 4))
	require.NoError(t, err)
	require.NoError(t, m.Close())

	one, err := os.ReadFile(path)
	require.NoError(t, err)

	long := make([]byte, 200<<10)

	require.NoError(t, os.WriteFile(path, append(append([]byte{}, one...), long...), 0o600))

	m, err = ResumeManifest(path)
	require.NoError(t, err)
	require.Len(t, m.Blocks(), 1)
	require.NoError(t, m.Close())

	cut, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, one, cut, "a zero tail of several pieces is cut")

	late := append([]byte{}, long...)
	late[len(late)-1] = 1
	bad := append(append([]byte{}, one...), late...)
	require.NoError(t, os.WriteFile(path, bad, 0o600))

	_, err = ResumeManifest(path)
	require.Error(t, err, "a non-zero byte past the first piece is damage")

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, bad, after, "nothing is cut")
}

// Only one process writes a manifest: a second ResumeManifest, or a resume of a manifest still being
// created, fails at once, and closing the writer releases it.
func TestManifestHasOneWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m")

	m, err := CreateManifest(path, testHeader())
	require.NoError(t, err)

	_, err = ResumeManifest(path)
	require.ErrorContains(t, err, "another process", "the creator still holds it")

	require.NoError(t, m.Close())

	first, err := ResumeManifest(path)
	require.NoError(t, err)

	_, err = ResumeManifest(path)
	require.ErrorContains(t, err, "another process")

	ro, err := OpenManifest(path)
	require.NoError(t, err, "reading needs no lock")
	require.NoError(t, ro.Close())

	require.NoError(t, first.Close())

	again, err := ResumeManifest(path)
	require.NoError(t, err)
	require.NoError(t, again.Close())
}

// A header, end or unknown record claiming a huge length is refused before anything is sized from
// the claim. A sparse file makes the claim fit the file without writing a gigabyte.
func TestManifestChecksRecordLengthsBeforeAllocating(t *testing.T) {
	const claimed = 1 << 30

	for name, prefix := range map[string]struct {
		lead []byte
		typ  byte
	}{
		"huge header":    {nil, recordHeader},
		"huge end":       {craft(headerRecord())[5:], recordEnd},
		"unknown record": {craft(headerRecord())[5:], 'Z'},
	} {
		head := append([]byte{prefix.typ}, binary.LittleEndian.AppendUint64(nil, claimed)...)
		head = binary.LittleEndian.AppendUint32(head, crc32.Checksum(head, crcTable))

		b := append(append([]byte(manifestMagic), manifestVersion), prefix.lead...)
		b = append(b, head...)

		path := filepath.Join(t.TempDir(), "m")
		require.NoError(t, os.WriteFile(path, b, 0o600))
		require.NoError(t, os.Truncate(path, int64(len(b))+claimed+frameTail), "a sparse file the claim fits")

		var err error

		n := allocatedBy(func() { _, err = OpenManifest(path) })
		require.Error(t, err, name)
		require.Less(t, n, uint64(8<<20), "%s: allocated %d bytes", name, n)
	}
}

// allocatedBy returns the bytes fn allocates.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)

	return after.TotalAlloc - before.TotalAlloc
}

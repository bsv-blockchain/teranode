package options

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOptionsCalculatePrefix(t *testing.T) {
	tests := []struct {
		filename   string
		hashPrefix int
		expected   string
	}{
		{"1234567890abcdef", 0, ""},
		{"1234567890abcdef", 1, "1"},
		{"1234567890abcdef", 2, "12"},
		{"1234567890abcdef", 3, "123"},
		{"1234567890abcdef", 4, "1234"},
		{"1234567890abcdef", 5, "12345"},
		{"1234567890abcdef", 6, "123456"},
		{"1234567890abcdef", -1, "f"},
		{"1234567890abcdef", -2, "ef"},
		{"1234567890abcdef", -3, "def"},
		{"1234567890abcdef", -4, "cdef"},
		{"1234567890abcdef", -5, "bcdef"},
		{"1234567890abcdef", -6, "abcdef"},
	}

	for _, test := range tests {
		o := &Options{
			HashPrefix: test.hashPrefix,
		}
		assert.Equal(t, test.expected, o.CalculatePrefix(test.filename))
	}
}

func TestOptionsConstructFilename(t *testing.T) {
	// Get a temporary directory
	tempDir, err := os.MkdirTemp("", "test")
	require.NoError(t, err)

	defer func() {
		_ = os.RemoveAll(tempDir)
	}()

	tests := []struct {
		name         string
		key          []byte
		fileType     fileformat.FileType
		storeOptions []StoreOption
		fileOptions  []FileOption
		expected     string
	}{
		{
			name:         "Default",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: nil,
			fileOptions:  nil,
			expected:     tempDir + "/79656b.testing",
		},
		{
			name:         "With_FileName",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: nil,
			fileOptions:  []FileOption{WithFilename("filename-1234")},
			expected:     tempDir + "/filename-1234.testing",
		},
		{
			name:         "With_SubDirectory",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithDefaultSubDirectory("./data/")},
			fileOptions:  nil,
			expected:     tempDir + "/data/79656b.testing",
		},
		{
			name:         "With_FileName_and_SubDirectory",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithDefaultSubDirectory("./data2/")},
			fileOptions:  []FileOption{WithFilename("filename-5678")},
			expected:     tempDir + "/data2/filename-5678.testing",
		},
		{
			name:         "With_Absolute_SubDirectory",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithDefaultSubDirectory("/data3/")},
			fileOptions:  nil,
			expected:     tempDir + "/data3/79656b.testing",
		},
		{
			name:        "With_FileExtension",
			key:         []byte("key"),
			fileType:    fileformat.FileTypeTesting,
			fileOptions: nil,
			expected:    tempDir + "/79656b.testing",
		},
		{
			name:         "With_FileName_and_FileExtension",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithDefaultSubDirectory("./data4/")},
			fileOptions:  []FileOption{WithFilename("filename-1234")},
			expected:     tempDir + "/data4/filename-1234.testing",
		},
		// WithHashPrefix
		{
			name:         "WithHashPrefix",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithHashPrefix(1)},
			fileOptions:  nil,
			expected:     tempDir + "/7/79656b.testing",
		},
		{
			name:         "WithHashPrefix and SubDirectory",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithDefaultSubDirectory("./data5/"), WithHashPrefix(2)},
			fileOptions:  nil,
			expected:     tempDir + "/data5/79/79656b.testing",
		},
		{
			name:         "WithHashPrefix and FileName",
			key:          []byte("key"),
			fileType:     fileformat.FileTypeTesting,
			storeOptions: []StoreOption{WithHashPrefix(-1)},
			fileOptions:  []FileOption{WithFilename("filename-1234a")},
			expected:     tempDir + "/a/filename-1234a.testing",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storeOptions := NewStoreOptions(tt.storeOptions...)

			o := MergeOptions(storeOptions, tt.fileOptions)

			result, err := o.ConstructFilename(tempDir, tt.key, tt.fileType)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestValidatePathWithinBase(t *testing.T) {
	absBase := t.TempDir()

	tests := []struct {
		name    string
		base    string
		target  string
		wantErr bool
	}{
		{name: "absolute base, target inside", base: absBase, target: absBase + "/sub/file.testing"},
		{name: "absolute base, target is base", base: absBase, target: absBase},
		{name: "absolute base, dot-dot escape", base: absBase, target: absBase + "/../outside", wantErr: true},
		{name: "absolute base, escape through a subdirectory", base: absBase, target: absBase + "/sub/../../outside", wantErr: true},
		{name: "absolute base, sibling sharing the prefix", base: absBase, target: absBase + "2/file.testing", wantErr: true},
		{name: "relative base, target inside", base: "data", target: "data/sub/file.testing"},
		{name: "relative base, dot-dot escape", base: "data", target: "data/../outside", wantErr: true},
		{name: "empty base, target inside the working directory", base: "", target: "sub/file.testing"},
		{name: "empty base, dot-dot escape", base: "", target: "../outside", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatePathWithinBase(tt.base, tt.target)
			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestNewFileOptions(t *testing.T) {
	t.Run("Empty options", func(t *testing.T) {
		opts := NewFileOptions()
		assert.NotNil(t, opts)
		assert.Equal(t, uint32(0), opts.BlockHeightRetention)
		assert.Empty(t, opts.SubDirectory)
		assert.False(t, opts.AllowOverwrite)
	})

	t.Run("With multiple options", func(t *testing.T) {
		opts := NewFileOptions(
			WithFilename("test.txt"),
			WithSubDirectory("subdir"),
		)
		assert.Equal(t, "test.txt", opts.Filename)
		assert.Equal(t, "subdir", opts.SubDirectory)
	})
}

func TestTTLOptions(t *testing.T) {
	bhr := uint32(5)

	t.Run("WithDefaultTTL", func(t *testing.T) {
		opts := NewStoreOptions(WithDefaultBlockHeightRetention(bhr))
		assert.Equal(t, bhr, opts.BlockHeightRetention)
	})

	t.Run("WithDAH", func(t *testing.T) {
		opts := NewFileOptions(WithDeleteAt(bhr))
		assert.Equal(t, bhr, opts.DAH)
	})
}

func TestDirectoryOptions(t *testing.T) {
	t.Run("WithSubDirectory", func(t *testing.T) {
		opts := NewFileOptions(WithSubDirectory("custom/path"))
		assert.Equal(t, "custom/path", opts.SubDirectory)
	})
}

func TestAllowOverwriteOption(t *testing.T) {
	t.Run("WithAllowOverwrite", func(t *testing.T) {
		opts := NewFileOptions(WithAllowOverwrite(true))
		assert.True(t, opts.AllowOverwrite)
	})
}

func TestFileOptionsToQuery(t *testing.T) {
	t.Run("Empty options", func(t *testing.T) {
		query := FileOptionsToQuery(fileformat.FileTypeTesting)
		assert.Len(t, query, 1)
		assert.Equal(t, fileformat.FileTypeTesting.String(), query.Get("fileType"))
	})

	t.Run("All options", func(t *testing.T) {
		bhr := uint32(5)

		opts := []FileOption{
			WithDeleteAt(bhr),
			WithFilename("test.txt"),
			WithAllowOverwrite(true),
			WithFormatVersion(fileformat.FormatVersion2),
			WithSingleAttempt(),
		}

		query := FileOptionsToQuery(fileformat.FileTypeSubtreeMeta, opts...)

		// The blob server reads it back.
		carried, err := QueryToFileOptions(query)
		require.NoError(t, err)
		require.True(t, MergeOptions(NewStoreOptions(), carried).SingleAttempt)

		assert.Equal(t, "5", query.Get("dah"))
		assert.Equal(t, "test.txt", query.Get("filename"))
		assert.Equal(t, "2", query.Get(FormatVersionQueryParam))
		assert.Equal(t, fileformat.FileTypeSubtreeMeta.String(), query.Get("fileType"))
		assert.Empty(t, query.Get("allowOverwrite"), "FileOptionsToQuery never emits overwrite; only HTTPStore.SetFromReader adds it, to a POST")
	})
}

func TestQueryToFileOptions(t *testing.T) {
	t.Run("Empty query", func(t *testing.T) {
		query := url.Values{}
		opts, err := QueryToFileOptions(query)
		require.NoError(t, err)
		assert.Empty(t, opts)
	})

	t.Run("All query parameters", func(t *testing.T) {
		query := url.Values{
			"blockHeightRetention":  []string{"5"},
			"filename":              []string{"test.txt"},
			"allowOverwrite":        []string{"true"},
			FormatVersionQueryParam: []string{"2"},
		}

		opts, err := QueryToFileOptions(query)
		require.NoError(t, err)
		options := NewFileOptions(opts...)

		assert.Equal(t, uint32(5), options.DAH)
		assert.Equal(t, "test.txt", options.Filename)
		assert.Equal(t, fileformat.FormatVersion2, options.FormatVersion)
		assert.False(t, options.AllowOverwrite, "QueryToFileOptions must never reconstruct overwrite")
	})

	// A version the server does not write is refused rather than written under another header.
	t.Run("Unknown format version", func(t *testing.T) {
		for _, version := range []string{"0", "1", "3", "two"} {
			_, err := QueryToFileOptions(url.Values{FormatVersionQueryParam: []string{version}})
			require.Error(t, err, version)
			require.True(t, errors.Is(err, errors.ErrInvalidArgument), "got %v", err)
		}
	})

	t.Run("Invalid DAH", func(t *testing.T) {
		query := url.Values{
			"dah": []string{"invalid"},
		}

		opts, err := QueryToFileOptions(query)
		require.NoError(t, err)
		options := NewFileOptions(opts...)
		assert.Equal(t, uint32(0), options.DAH)
	})
}

// filenameCases is the shared table for every layer that accepts a caller-supplied filename:
// the HTTP query parser, the file backend and (in its own package) the S3 backend.
var filenameCases = []struct {
	name     string
	filename string
	valid    bool
}{
	{"plain basename", "lastProcessed", true},
	{"basename with extension", "lastProcessed.dat", true},
	{"hex hash with extension", "0000000000000000000000000000000000000000000000000000000000000000.block", true},
	{"dots inside name", "a.b.c", true},
	{"leading dot", ".hidden", true},
	{"literal percent in name", "a%b", true},
	{"embedded dotdot without separator", "a..b", true},
	{"max length", strings.Repeat("a", MaxFilenameLength), true},

	{"empty", "", false},
	{"dot", ".", false},
	{"dotdot", "..", false},
	{"parent traversal slash", "../../tenant-b/private.block", false},
	{"parent traversal backslash", `..\..\tenant-b\private.block`, false},
	{"absolute unix", "/etc/passwd", false},
	{"absolute windows", `C:\Windows\system32`, false},
	{"windows volume only", "C:", false},
	{"nested relative", "sub/dir/file", false},
	{"repeated separators", "a//b", false},
	{"trailing slash", "name/", false},
	{"nul byte", "name\x00.dat", false},
	{"percent-encoded slash", "..%2F..%2Fsecret", false},
	{"percent-encoded slash lowercase", "..%2f..%2fsecret", false},
	{"percent-encoded backslash", "..%5C..%5Csecret", false},
	{"percent-encoded dot", "%2e%2e", false},
	{"percent-encoded dot uppercase", "%2E%2E", false},
	{"percent-encoded nul", "name%00.dat", false},
	{"too long", strings.Repeat("a", MaxFilenameLength+1), false},
}

func TestValidateFilename(t *testing.T) {
	for _, tc := range filenameCases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateFilename(tc.filename)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.ErrInvalidArgument), "expected invalid-argument error, got %v", err)
			}
		})
	}
}

func TestQueryToFileOptionsRejectsUnsafeFilename(t *testing.T) {
	for _, tc := range filenameCases {
		if tc.filename == "" {
			// An absent filename is simply "no filename option"; covered by "Empty query".
			continue
		}

		t.Run(tc.name, func(t *testing.T) {
			opts, err := QueryToFileOptions(url.Values{"filename": []string{tc.filename}})
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, tc.filename, NewFileOptions(opts...).Filename)
			} else {
				require.Error(t, err)
				require.Nil(t, opts)
			}
		})
	}
}

func TestConstructFilenameRejectsUnsafeFilename(t *testing.T) {
	base := t.TempDir()

	for _, tc := range filenameCases {
		if tc.filename == "" {
			// Empty means "derive from the hash"; the hash path is covered by TestOptionsConstructFilename.
			continue
		}

		t.Run(tc.name, func(t *testing.T) {
			o := NewFileOptions(WithFilename(tc.filename))

			got, err := o.ConstructFilename(base, []byte{0x01}, fileformat.FileTypeTesting)
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, filepath.Join(base, tc.filename+"."+fileformat.FileTypeTesting.String()), got)
			} else {
				require.Error(t, err)
				require.Empty(t, got)
			}
		})
	}
}

// TestConstructFilenameRejectsParentHashPrefix covers names that ValidateFilename accepts but
// whose hash prefix is "..": joined as a folder, that prefix would step out of SubDirectory.
func TestConstructFilenameRejectsParentHashPrefix(t *testing.T) {
	base := t.TempDir()
	ext := "." + fileformat.FileTypeTesting.String()

	tests := []struct {
		name       string
		filename   string
		hashPrefix int
		want       string // relative to base; empty means the name must be refused
	}{
		{"leading dots, prefix 2", "..x", 2, ""},
		{"trailing dots, prefix -2", "x..", -2, ""},
		{"inner dots, prefix 2", "a..b", 2, filepath.Join("sub", "a.", "a..b"+ext)},
		{"leading dots, prefix 3", "..x", 3, filepath.Join("sub", "..x", "..x"+ext)},
		// The prefix "." cleans away, so the file sits directly in SubDirectory.
		{"single dot, prefix 1", ".x", 1, filepath.Join("sub", ".x"+ext)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			o := NewFileOptions(WithFilename(tc.filename))
			o.SubDirectory = "sub"
			o.HashPrefix = tc.hashPrefix

			got, err := o.ConstructFilename(base, nil, fileformat.FileTypeTesting)
			if tc.want == "" {
				require.Error(t, err)
				require.Empty(t, got)

				return
			}

			require.NoError(t, err)
			require.Equal(t, filepath.Join(base, tc.want), got)
		})
	}
}

// TestQueryToFileOptions_IgnoresAllowOverwrite pins the fix for issue 4841: the server reads
// the overwrite flag only in handleSet, for an authenticated POST, so it must never come back
// through this function, which runs for every method.
func TestQueryToFileOptions_IgnoresAllowOverwrite(t *testing.T) {
	query := url.Values{"allowOverwrite": []string{"true"}}

	opts, err := QueryToFileOptions(query)
	require.NoError(t, err)

	options := NewFileOptions(opts...)
	require.False(t, options.AllowOverwrite)
}

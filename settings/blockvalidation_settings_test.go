package settings_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/bsv-blockchain/teranode/settings"
	"github.com/stretchr/testify/require"
)

// unreadBlockValidationSettings returns the BlockValidationSettings fields that no production code
// reads, by key. It parses every non-test Go file outside the settings package and the test trees.
// A field counts as read in X.BlockValidation.Field, and in v.Field where v holds the struct (a
// variable assigned from X.BlockValidation, or a parameter of type BlockValidationSettings).
func unreadBlockValidationSettings(t *testing.T) []string {
	t.Helper()

	root, err := filepath.Abs("..")
	require.NoError(t, err)

	read := map[string]bool{}
	fset := token.NewFileSet()

	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, _ := filepath.Rel(root, path)

		if d.IsDir() {
			switch {
			case strings.HasPrefix(d.Name(), "."), d.Name() == "node_modules", d.Name() == "testhelpers",
				rel == "settings", rel == "test", rel == filepath.Join("util", "test"), rel == "ui":
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}

		collectBlockValidationReads(file, read)

		return nil
	})
	require.NoError(t, err)

	var unread []string

	typ := reflect.TypeOf(settings.BlockValidationSettings{})
	for i := range typ.NumField() {
		if f := typ.Field(i); !read[f.Name] {
			unread = append(unread, f.Tag.Get("key"))
		}
	}

	slices.Sort(unread)

	return unread
}

func collectBlockValidationReads(file *ast.File, read map[string]bool) {
	holders := map[string]bool{}

	isSettingsType := func(e ast.Expr) bool {
		if star, ok := e.(*ast.StarExpr); ok {
			e = star.X
		}

		sel, ok := e.(*ast.SelectorExpr)

		return ok && sel.Sel.Name == "BlockValidationSettings"
	}

	isBlockValidation := func(e ast.Expr) bool {
		if u, ok := e.(*ast.UnaryExpr); ok {
			e = u.X
		}

		sel, ok := e.(*ast.SelectorExpr)

		return ok && sel.Sel.Name == "BlockValidation"
	}

	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for i, rhs := range n.Rhs {
				if id, ok := n.Lhs[min(i, len(n.Lhs)-1)].(*ast.Ident); ok && isBlockValidation(rhs) {
					holders[id.Name] = true
				}
			}
		case *ast.Field:
			if isSettingsType(n.Type) {
				for _, name := range n.Names {
					holders[name.Name] = true
				}
			}
		}

		return true
	})

	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		switch x := sel.X.(type) {
		case *ast.SelectorExpr:
			if x.Sel.Name == "BlockValidation" {
				read[sel.Sel.Name] = true
			}
		case *ast.Ident:
			if holders[x.Name] {
				read[sel.Sel.Name] = true
			}
		}

		return true
	})
}

// GAP-BV-033: read into BlockValidationSettings and used by nothing.
var knownUnreadBlockValidationSettings = []string{
	"blockvalidation_batch_missing_transactions",
	"blockvalidation_catchupConcurrency",
	"blockvalidation_check_subtree_from_block_timeout",
	"blockvalidation_extend_transaction_timeout",
	"blockvalidation_get_block_transactions_concurrency",
	"blockvalidation_localSetTxMinedConcurrency",
	"blockvalidation_missingTransactionsBatchSize",
	"blockvalidation_processTxMetaUsingCache_BatchSize",
	"blockvalidation_processTxMetaUsingCache_Concurrency",
	"blockvalidation_processTxMetaUsingCache_MissingTxThreshold",
	"blockvalidation_skipCheckParentMined",
	"blockvalidation_subtreeFoundChConcurrency",
	"blockvalidation_validateBlockSubtreesConcurrency",
	"blockvalidation_validation_retry_sleep",
}

// BV-CONFIG-006: production code reads every BlockValidation setting but the ones GAP-BV-033
// lists. A new setting nothing reads fails here, and so does a listed one that is now read.
func TestBlockValidationSettingsAreRead(t *testing.T) {
	require.Equal(t, knownUnreadBlockValidationSettings, unreadBlockValidationSettings(t))
}

//go:build ignore

// test-names prints the Test, Fuzz and Example functions declared in a package's test files that
// a go test -run or -skip pattern matches. It reads them with Go's parser, names them by go test's
// rules (a lowercase letter after the prefix, or TestMain(*testing.M), is not a test) and matches
// with Go's regexp, as go test does. Usage: go run .github/scripts/test-names.go <pattern> <package dir>
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

func main() {
	if len(os.Args) != 3 {
		fail(fmt.Errorf("usage: test-names <pattern> <package dir>"))
	}

	pattern, err := regexp.Compile(os.Args[1])
	if err != nil {
		fail(err)
	}

	files, err := filepath.Glob(filepath.Join(os.Args[2], "*_test.go"))
	if err != nil {
		fail(err)
	}

	var names []string

	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			fail(err)
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil {
				continue
			}

			if isTestFunc(fn) && pattern.MatchString(fn.Name.Name) {
				names = append(names, fn.Name.Name)
			}
		}
	}

	sort.Strings(names)
	fmt.Println(strings.Join(names, " "))
}

func isTestFunc(fn *ast.FuncDecl) bool {
	name := fn.Name.Name
	if name == "TestMain" && takesTestingM(fn) {
		return false
	}

	for _, prefix := range []string{"Test", "Fuzz", "Example"} {
		if strings.HasPrefix(name, prefix) {
			next, _ := utf8.DecodeRuneInString(name[len(prefix):])
			return len(name) == len(prefix) || !unicode.IsLower(next)
		}
	}

	return false
}

// takesTestingM reports whether fn's one parameter is a *testing.M, which makes TestMain the
// package's harness rather than a test.
func takesTestingM(fn *ast.FuncDecl) bool {
	params := fn.Type.Params.List
	if len(params) != 1 || len(params[0].Names) > 1 {
		return false
	}

	star, ok := params[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}

	sel, ok := star.X.(*ast.SelectorExpr)

	return ok && sel.Sel.Name == "M"
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "test-names:", err)
	os.Exit(2)
}

//go:build ignore

// test-names prints the Test, Fuzz and Example functions declared in a package's test files that
// a go test -run or -skip pattern matches. It reads them with Go's parser and matches with Go's
// regexp, as go test does. Usage: go run .github/scripts/test-names.go <pattern> <package dir>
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

			if isTestName(fn.Name.Name) && pattern.MatchString(fn.Name.Name) {
				names = append(names, fn.Name.Name)
			}
		}
	}

	sort.Strings(names)
	fmt.Println(strings.Join(names, " "))
}

func isTestName(name string) bool {
	return strings.HasPrefix(name, "Test") || strings.HasPrefix(name, "Fuzz") || strings.HasPrefix(name, "Example")
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "test-names:", err)
	os.Exit(2)
}

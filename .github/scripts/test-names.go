//go:build ignore

// test-names prints the Test, Fuzz and Example functions declared in a package's test files that
// a go test -run or -skip pattern matches. It reads only the files go build would compile with the
// given tags on this machine, names tests by go test's rules (a lowercase letter after the prefix
// is not a test, nor is a TestMain that takes no *T) and matches with Go's regexp, as go test does.
// Usage: go run .github/scripts/test-names.go [-tags "<tags>"] <pattern> <package dir>
package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/build"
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
	tags := flag.String("tags", "", "the build tags the tests are built with, space or comma separated")
	flag.Parse()

	if flag.NArg() != 2 {
		fail(fmt.Errorf("usage: test-names [-tags \"<tags>\"] <pattern> <package dir>"))
	}

	pattern, err := regexp.Compile(flag.Arg(0))
	if err != nil {
		fail(err)
	}

	dir := flag.Arg(1)

	files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		fail(err)
	}

	ctx := build.Default
	ctx.BuildTags = strings.FieldsFunc(*tags, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })

	var names []string

	for _, name := range files {
		// A file behind a build constraint the tags miss, or named with a leading _ or ., is never compiled.
		if match, err := ctx.MatchFile(dir, filepath.Base(name)); err != nil {
			fail(err)
		} else if !match {
			continue
		}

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
	if name == "TestMain" && !takesPointerTo(fn, "T") {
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

// takesPointerTo reports whether fn's one parameter is a *<name> or *<pkg>.<name>, the check
// go test makes, since a dot import of testing drops the package name.
func takesPointerTo(fn *ast.FuncDecl, name string) bool {
	params := fn.Type.Params.List
	if len(params) != 1 || len(params[0].Names) > 1 {
		return false
	}

	star, ok := params[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}

	if ident, ok := star.X.(*ast.Ident); ok {
		return ident.Name == name
	}

	sel, ok := star.X.(*ast.SelectorExpr)

	return ok && sel.Sel.Name == name
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "test-names:", err)
	os.Exit(2)
}
